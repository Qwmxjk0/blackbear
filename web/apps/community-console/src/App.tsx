import { useEvidencePoll } from "./evidence-poll";
import { CSSProperties, FormEvent, ReactNode, useEffect, useId, useMemo, useRef, useState } from "react";

type AuthMode = "loading" | "setup" | "login" | "authenticated";
type ViewName = "overview" | "instances" | "queries" | "monitors" | "activity" | "waits" | "blocking" | "resources" | "network" | "connections" | "users" | "storage" | "system";
type DatabaseEngine = "postgresql" | "mssql" | "clickhouse";

type User = { id: number; username: string; role: string; project_ids: string[] };
type ManagedUser = User & { disabled: boolean; created_at: string };
type StorageSettings = {
  control_database: string;
  outbox_directory: string;
  export_directory: string;
  telemetry_url: string;
  telemetry_database: string;
  detail_retention_days: number;
  rollup_retention_days: number;
  rollups_active: boolean;
  outbox_max_bytes: number;
};
type DatabaseScope = { project_id: string; environment: string; engine: string; instance_id: string; database_name: string };
type ConnectionConfig = {
  id: string;
  project_id: string;
  name: string;
  instance_id: string;
  environment: string;
  engine: string;
  host: string;
  port: number;
  bootstrap_database: string;
  username: string;
  tls_mode: string;
  credential_mode: "encrypted_v1" | "legacy_env" | "missing" | "unknown";
  credential_configured: boolean;
  status: string;
  last_checked_at: string | null;
};
type ConnectionInput = Omit<ConnectionConfig, "id" | "status" | "last_checked_at" | "credential_mode" | "credential_configured"> & { password: string };
type QueryObservation = {
  observation_id: string;
  observed_at: string | null;
  normalized_sql: string;
  fingerprint: string;
  calls: number;
  total_duration_ms: number;
  mean_duration_ms: number | null;
  rows: number;
  scope: DatabaseScope;
};
type DatabaseSession = {
  observed_at: string;
  scope: DatabaseScope;
  session_id: string;
  database_user: string;
  application: string;
  state: string;
  duration_ms: number;
  wait_event: string | null;
  query_summary: string;
};
type MonitoringOverview = {
  captured_at: string;
  fresh_until?: string | null;
  status: "healthy" | "warning" | "critical" | "stale" | "unknown";
  evidence: {
    schema_version: number;
    as_of: string | null;
    availability: "available" | "stale" | "restricted" | "unavailable" | "unsupported" | "unknown";
    coverage: "complete" | "partial" | "skipped";
    reason_code: string | null;
    results_may_be_stale: boolean;
    expected_scope_count: number;
    observed_scope_count: number;
    missing_scope_count: number;
    stale_scope_count: number;
    points_truncated: boolean;
    evidence_source: "synthetic_demo" | "database_connector";
  };
  summary: {
    database_time_ms: number;
    cpu_percent: number;
    active_sessions: number;
    blocked_sessions: number;
    operations_per_second: number;
    database_ingress_bytes_per_second: number;
    database_egress_bytes_per_second: number;
    telemetry_raw_bytes_per_second: number;
    telemetry_egress_bytes_per_second: number;
    cache_hit_percent: number;
    replication_lag_seconds: number;
  } | null;
  series: Array<{
    captured_at: string;
    database_time_ms: number;
    cpu_percent: number;
    active_sessions: number;
    database_ingress_bytes_per_second: number;
    database_egress_bytes_per_second: number;
    telemetry_egress_bytes_per_second: number;
  }>;
  waits: Array<{ class: string; total_time_ms: number }>;
  databases: Array<{
    scope: DatabaseScope;
    status: "healthy" | "warning" | "critical" | "stale" | "unknown";
    cpu_percent: number;
    memory_percent: number;
    active_sessions: number;
    blocked_sessions: number;
    operations_per_second: number;
    database_ingress_bytes_per_second: number;
    database_egress_bytes_per_second: number;
    telemetry_raw_bytes_per_second: number;
    telemetry_egress_bytes_per_second: number;
    cache_hit_percent: number;
    replication_lag_seconds: number;
  }>;
  sessions: DatabaseSession[];
};
type AvailableMonitoringOverview = MonitoringOverview & { summary: NonNullable<MonitoringOverview["summary"]> };
type CollectorTargetHealth = {
  schema_version: number;
  observed_at: string | null;
  scope: DatabaseScope;
  connector: string;
  status: "healthy" | "backing_off" | "degraded" | "circuit_open" | "stale" | "unknown" | "disabled";
  circuit_state: "closed" | "open" | "half_open";
  evidence_availability: "available" | "stale" | "restricted" | "unavailable" | "unsupported" | "unknown";
  evidence_coverage: "complete" | "partial" | "skipped";
  reason_code: string | null;
  consecutive_failures: number;
  last_duration_ms: number | null;
  last_observation_count: number | null;
  last_batch_bytes: number | null;
  last_collection_complete: boolean | null;
  effective_interval_seconds: number | null;
  next_attempt_at: string | null;
};
type TopQueriesResponse = {
  data: QueryObservation[];
  meta: {
    generated_at: string;
    fresh_until?: string | null;
    data_origin: "synthetic_demo" | "database_connector";
    as_of: string | null;
    collection_as_of: string | null;
    data_as_of: string | null;
    count: number;
    result_state: "available" | "partial_available" | "no_interval_activity" | "baseline_pending" | "reset_detected" | "gap_rebaseline" | "evidence_incomplete" | "evidence_unavailable" | "scope_selection_required";
    reason_code: string | null;
    overall_availability: MonitoringOverview["evidence"]["availability"];
    overall_coverage: MonitoringOverview["evidence"]["coverage"];
    expected_scope_count: number;
    scope_states: Array<{
      scope: DatabaseScope;
      result_state: string;
      availability: MonitoringOverview["evidence"]["availability"];
      coverage: MonitoringOverview["evidence"]["coverage"];
      reason_code: string | null;
      collection_as_of: string | null;
      data_as_of: string | null;
      suppressed_delta_count: number;
      suppression_reasons?: string[];
      window_start: string | null;
      window_end: string | null;
    }>;
  };
};
type ConnectionTestReport = {
  tested_at: string;
  duration_ms: number;
  engine_version: string;
  engine_variant: string | null;
  engine_edition: string | null;
  support_state: string;
  capabilities: Array<{ capability: string; state: string; reason_code: string | null }>;
};
type ConnectionTestResult = {
  connection: ConnectionConfig;
  report: ConnectionTestReport;
  eligible_for_enable: boolean;
  blocking_reasons: string[];
};
type CountComparison = "less_than" | "less_than_or_equal" | "greater_than" | "greater_than_or_equal" | "equal" | "not_equal";
type StatusCategoryDefinition = { id: string; value: string };
type CustomMonitorDefinition =
  | { type: "windowed_count" }
  | { type: "windowed_sum"; value_column: string; unit: string }
  | { type: "latest_record_age" }
  | { type: "windowed_missing_records"; expected_minimum_count: number }
  | { type: "windowed_status_distribution"; status_column: string; categories: StatusCategoryDefinition[] };
type CustomMonitorThreshold =
  | { comparison: CountComparison; value: number }
  | { target: "sum"; comparison: CountComparison; value: string; unit: string }
  | { target: "age_seconds"; comparison: CountComparison; value_seconds: number }
  | { target: "missing_count"; comparison: CountComparison; value: number }
  | { target: "status_count"; comparison: CountComparison; bucket_id: string; value: number };
type CustomMonitorMeasurement =
  | { type: "windowed_count"; count: number }
  | { type: "windowed_sum"; sum: string | null; population_count: number; unit: string }
  | { type: "latest_record_age"; latest_record_at: string | null; age_seconds_at_source: number | null }
  | { type: "windowed_missing_records"; observed_count: number; expected_minimum_count: number; missing_count: number }
  | { type: "windowed_status_distribution"; total_count: number; buckets: Array<{ id: string; count: number }>; other_count: number };
type CustomMonitor = {
  id: string; project_id: string; connection_id: string; name: string; schema_name: string; table_name: string; time_column: string;
  definition: CustomMonitorDefinition; interval_seconds: number; threshold: CustomMonitorThreshold | null; status: string; revision: number;
  schedule_generation: number; tested_generation: number | null; source_epoch: string | null; last_checked_at: string | null; next_run_at: string | null;
};
type CustomMonitorTarget = { id: string; project_id: string; engine: DatabaseEngine; name: string; environment: string; database_name: string };
type CustomMonitorRun = {
  run_id: string; run_kind: "manual_test" | "scheduled"; monitor_id: string; scheduled_at: string; completed_at: string;
  source_as_of: string | null; fresh_until: string | null; window_start: string | null; window_end: string | null; count?: number | null; measurement?: CustomMonitorMeasurement | null;
  availability: MonitoringOverview["evidence"]["availability"]; coverage: MonitoringOverview["evidence"]["coverage"];
  reason_code: string | null; threshold_state: "breached" | "within_configured_threshold" | "unknown" | "not_configured";
  threshold_state_at_collection: "breached" | "within_configured_threshold" | "unknown" | "not_configured";
  current_threshold_state: "breached" | "within_configured_threshold" | "unknown" | "not_configured";
  database_operation_duration_ms: number | null; missed_intervals: number;
};
type Filters = { project: string; environment: string; engine: string; instance: string; database: string };
type InstanceHealth = { scope: DatabaseScope; status: "healthy" | "warning" | "critical" | "stale" | "unknown"; databases: string[]; cpu_percent: number; memory_percent: number; active_sessions: number; operations_per_second: number; cache_hit_percent: number; replication_lag_seconds: number };

const number = new Intl.NumberFormat();
const decimal = new Intl.NumberFormat(undefined, { maximumFractionDigits: 1 });
const sourceUrl = import.meta.env.VITE_BLACKBEAR_SOURCE_URL ?? "https://github.com/Qwmxjk0/blackbear";
const navigation: Array<{ group: string; items: Array<{ view: ViewName; label: string; icon: IconName; adminOnly?: boolean; mobilePrimary?: boolean }> }> = [
  { group: "Observe", items: [
    { view: "overview", label: "Overview", icon: "overview", mobilePrimary: true },
    { view: "queries", label: "Query analytics", icon: "query", mobilePrimary: true },
    { view: "monitors", label: "Custom monitors", icon: "gauge" },
  ] },
  { group: "Operate", items: [
    { view: "connections", label: "Connections", icon: "plug", adminOnly: true, mobilePrimary: true },
    { view: "users", label: "Users & permissions", icon: "users", adminOnly: true },
    { view: "storage", label: "Storage", icon: "storage", adminOnly: true },
    { view: "system", label: "System health", icon: "shield", mobilePrimary: true },
  ] },
];

export function App() {
  const [mode, setMode] = useState<AuthMode>("loading");
  const [user, setUser] = useState<User | null>(null);

  useEffect(() => {
    let active = true;
    void (async () => {
      try {
        const status = await requestJson<{ needs_setup: boolean }>("/api/v1/auth/status");
        if (!active) return;
        if (status.needs_setup) return setMode("setup");
        const currentUser = await requestJson<User>("/api/v1/auth/me");
        if (!active) return;
        setUser(currentUser);
        setMode("authenticated");
      } catch {
        if (active) setMode("login");
      }
    })();
    return () => { active = false; };
  }, []);

  if (mode === "loading") return <LoadingScreen />;
  if (mode === "setup" || mode === "login") {
    return <AuthScreen mode={mode} onAuthenticated={(nextUser) => { setUser(nextUser); setMode("authenticated"); }} />;
  }
  return <ConsoleShell user={user!} onSignedOut={() => { setUser(null); setMode("login"); }} />;
}

function Brand({ large = false }: { large?: boolean }) {
  return (
    <span className={`brand${large ? " brand-large" : ""}`}>
      <span className="brand-mark"><img src="/brand/blackbear-logo.svg" alt="" /></span>
      <span className="brand-word">Blackbear</span>
    </span>
  );
}

function LoadingScreen() {
  return <main className="centered-page"><Brand large /><p className="muted">Checking local node…</p></main>;
}

function AuthScreen({ mode, onAuthenticated }: { mode: "setup" | "login"; onAuthenticated: (user: User) => void }) {
  const [username, setUsername] = useState("");
  const [password, setPassword] = useState("");
  const [error, setError] = useState<string | null>(null);
  const [submitting, setSubmitting] = useState(false);
  const isSetup = mode === "setup";

  async function submit(event: FormEvent) {
    event.preventDefault();
    setSubmitting(true);
    setError(null);
    try {
      const session = await requestJson<{ user: User }>(isSetup ? "/api/v1/auth/setup" : "/api/v1/auth/login", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ username, password }),
      });
      onAuthenticated(session.user);
    } catch (reason) {
      setError(reason instanceof Error ? reason.message : "Authentication failed");
    } finally {
      setSubmitting(false);
    }
  }

  return (
    <main className="auth-layout">
      <section className="auth-intro">
        <Brand large />
        <div className="auth-copy">
          <img className="auth-bear" src="/brand/blackbear-logo.svg" alt="" />
          <p className="eyebrow">Database operations</p>
          <h1>{isSetup ? "Secure your local node." : "Welcome back."}</h1>
          <p>{isSetup ? "Create the first local administrator, then connect a database through a guided and secure setup." : "Sign in to review query evidence and operate database monitoring safely."}</p>
        </div>
        <p className="security-note">Argon2id · HttpOnly session · SQLite control state · <a href={sourceUrl} rel="noreferrer" target="_blank">Source (AGPL-3.0)</a></p>
      </section>
      <section className="auth-card">
        <p className="eyebrow">{isSetup ? "First-time setup" : "Local account"}</p>
        <h2>{isSetup ? "Create administrator" : "Sign in"}</h2>
        <form onSubmit={submit}>
          <label>Username<input autoComplete="username" autoFocus minLength={3} maxLength={64} onChange={(event) => setUsername(event.target.value)} placeholder="dba.admin" required value={username} /></label>
          <label>Password<input autoComplete={isSetup ? "new-password" : "current-password"} minLength={12} maxLength={128} onChange={(event) => setPassword(event.target.value)} placeholder="At least 12 characters" required type="password" value={password} /></label>
          {error ? <p className="form-error" role="alert">{error}</p> : null}
          <button className="primary-button" disabled={submitting} type="submit">{submitting ? "Please wait…" : isSetup ? "Create admin" : "Sign in"}</button>
        </form>
      </section>
    </main>
  );
}

function ConsoleShell({ user, onSignedOut }: { user: User; onSignedOut: () => void }) {
  const [view, setView] = useState<ViewName>(() => viewFromPath());
  const [filters, setFilters] = useState<Filters>(() => filtersFromUrl());
  const [scopes, setScopes] = useState<DatabaseScope[]>([]);
  const [connections, setConnections] = useState<ConnectionConfig[]>([]);
  const [error, setError] = useState<string | null>(null);
  const [mobileMenuOpen, setMobileMenuOpen] = useState(false);

  useEffect(() => {
    const pop = () => { setView(viewFromPath()); setFilters(filtersFromUrl()); };
    window.addEventListener("popstate", pop);
    return () => window.removeEventListener("popstate", pop);
  }, []);

  useEffect(() => {
    void requestJson<{ data: DatabaseScope[] }>("/api/v1/inventory/scopes")
      .then((result) => setScopes(result.data))
      .catch((reason) => handleRequestError(reason, setError, onSignedOut));
    if (user.role === "admin") {
      void requestJson<{ data: ConnectionConfig[] }>("/api/v1/connections")
        .then((result) => setConnections(result.data))
        .catch((reason) => handleRequestError(reason, setError, onSignedOut));
    }
  }, [onSignedOut, user.role]);

  const parameters = scopeParameters(filters).toString();
  const monitoringPoll = useEvidencePoll(`monitoring:${parameters}`, async (signal) => {
    const data = await requestJson<MonitoringOverview>(`/api/v1/monitoring/overview?${parameters}`, { signal });
    return { data, generatedAt: data.captured_at, freshUntil: data.fresh_until };
  });
  const queryPoll = useEvidencePoll(`queries:${parameters}`, async (signal) => {
    const data = await requestJson<TopQueriesResponse>(`/api/v1/queries/top?limit=20&${parameters}`, { signal });
    return { data, generatedAt: data.meta.generated_at, freshUntil: data.meta.fresh_until };
  });
  const healthPoll = useEvidencePoll(`health:${parameters}`, async (signal) => {
    const reply = await requestJson<{ generated_at: string; fresh_until?: string | null; data: CollectorTargetHealth[] }>(`/api/v1/collector/health?${parameters}`, { signal });
    return { data: reply.data, generatedAt: reply.generated_at, freshUntil: reply.fresh_until };
  });
  const telemetryError = queryPoll.error ?? monitoringPoll.error;
  useEffect(() => { if (telemetryError) handleRequestError(telemetryError, setError, onSignedOut); else setError(null); }, [telemetryError, onSignedOut]);
  const monitoring = monitoringPoll.data && (monitoringPoll.current || !hasMonitoringEvidence(monitoringPoll.data) ? monitoringPoll.data : {
    ...monitoringPoll.data, status: "unknown" as const, summary: null, series: [], databases: [], sessions: [], waits: [],
    evidence: { ...monitoringPoll.data.evidence, availability: "unknown" as const, coverage: "partial" as const, results_may_be_stale: true, reason_code: "revalidation_required" },
  });
  const queries = queryPoll.data && (queryPoll.current || !["available", "partial_available", "no_interval_activity"].includes(queryPoll.data.meta.result_state) ? queryPoll.data : {
    ...queryPoll.data, data: [], meta: { ...queryPoll.data.meta, count: 0, result_state: "evidence_unavailable" as const, overall_availability: "unknown" as const, overall_coverage: "partial" as const, reason_code: "revalidation_required",
      scope_states: queryPoll.data.meta.scope_states.map((scope) => ({ ...scope, result_state: "evidence_unavailable", availability: "unknown" as const, coverage: "partial" as const, reason_code: "revalidation_required" })) },
  });
  const collectorHealth = healthPoll.current ? healthPoll.data ?? [] : [];

  const options = useMemo(() => scopeOptions(scopes, connections, filters), [scopes, connections, filters]);
  const blocked = monitoring?.sessions.filter((session) => session.state === "blocked").length ?? 0;
  const visibleNavigationItems = navigation.flatMap((group) => group.items).filter((item) => !item.adminOnly || user.role === "admin");
  const secondaryNavigationItems = visibleNavigationItems.filter((item) => !item.mobilePrimary);

  function navigate(nextView: ViewName) {
    setView(nextView);
    setMobileMenuOpen(false);
    window.history.pushState(null, "", `/${nextView}${window.location.search}`);
  }

  function changeFilter(key: keyof Filters, value: string) {
    const next = { ...filters, [key]: value };
    if (key === "project") { next.environment = ""; next.instance = ""; next.database = ""; }
    if (key === "environment" || key === "engine") { next.instance = ""; next.database = ""; }
    if (key === "instance") next.database = "";
    setFilters(next);
    writeFiltersToUrl(next);
  }

  async function signOut() {
    await fetch("/api/v1/auth/logout", { method: "POST" });
    onSignedOut();
  }

  return (
    <div className="app-shell">
      <aside className="sidebar">
        <button aria-label="Blackbear overview" className="sidebar-brand" onClick={() => navigate("overview")} type="button"><Brand /></button>
        <nav aria-label="Primary navigation">
          {navigation.map((group) => (
            <div className="nav-group" key={group.group}>
              <p>{group.group}</p>
              {group.items.filter((item) => !item.adminOnly || user.role === "admin").map((item) => (
                <button aria-label={item.label} className={`${view === item.view ? "active " : ""}${item.mobilePrimary ? "mobile-primary" : "mobile-secondary"}`.trim()} key={item.view} onClick={() => navigate(item.view)} type="button">
                  <NavIcon name={item.icon} /><span>{item.label}</span>
                  {item.view === "blocking" && blocked > 0 ? <b>{blocked}</b> : null}
                </button>
              ))}
            </div>
          ))}
          {secondaryNavigationItems.length ? <button aria-controls="mobile-navigation-menu" aria-expanded={mobileMenuOpen} aria-label="More navigation" className={`mobile-more${secondaryNavigationItems.some((item) => item.view === view) ? " active" : ""}`} onClick={() => setMobileMenuOpen((current) => !current)} type="button"><NavIcon name="more" /><span>More</span></button> : null}
        </nav>
        <a className="sidebar-source" href={sourceUrl} rel="noreferrer" target="_blank">Source code · AGPL-3.0</a>
        <div className="sidebar-account">
          <span className="avatar">{user.username.slice(0, 2).toUpperCase()}</span>
          <span><strong>{user.username}</strong><small>{user.role}</small></span>
          <button aria-label="Sign out" onClick={() => void signOut()} type="button">↗</button>
        </div>
      </aside>

      {mobileMenuOpen ? <div className="mobile-menu-backdrop" onClick={() => setMobileMenuOpen(false)} role="presentation"><section aria-label="More navigation" className="mobile-menu" id="mobile-navigation-menu" onClick={(event) => event.stopPropagation()}><header><div><strong>More</strong><span>Monitoring and administration</span></div><button aria-label="Close navigation menu" onClick={() => setMobileMenuOpen(false)} type="button">×</button></header><div>{secondaryNavigationItems.map((item) => <button className={view === item.view ? "active" : ""} key={item.view} onClick={() => navigate(item.view)} type="button"><NavIcon name={item.icon} /><span>{item.label}</span></button>)}</div></section></div> : null}

      <section className="workspace">
        <header className="scope-header">
          <div className="scope-controls">
            <ScopeSelect label="Project" value={filters.project} options={options.projects} onChange={(value) => changeFilter("project", value)} />
            <ScopeSelect label="Environment" value={filters.environment} options={options.environments} onChange={(value) => changeFilter("environment", value)} />
            <ScopeSelect label="Instance" value={filters.instance} options={options.instances} optionLabels={options.instanceLabels} onChange={(value) => changeFilter("instance", value)} />
            <ScopeSelect label="Database" value={filters.database} options={options.databases} onChange={(value) => changeFilter("database", value)} />
            <span className="scope-divider" />
            <ScopeSelect label="Engine filter" value={filters.engine} options={options.engines} onChange={(value) => changeFilter("engine", value)} />
          </div>
          <div className="header-actions"><span>{view === "queries" ? queryWindowLabel(queries) : "Latest monitoring sample"}</span><span className={`health-pill ${view === "queries" ? queryHealthTone(queries) : monitoring?.status ?? "loading"}`}><i />{view === "queries" && queries ? humanize(queries.meta.result_state) : monitoring ? humanize(monitoring.status) : "Loading"}</span></div>
        </header>

        <main className="console-content">
          <PageHeading view={view} capturedAt={view === "queries" ? queries?.meta.data_as_of ?? undefined : monitoring?.evidence.as_of ?? undefined} />
          <HierarchyBar filters={filters} />
          {queries?.meta.data_origin === "synthetic_demo" || monitoring?.evidence.evidence_source === "synthetic_demo" ? <div className="notice" role="status"><strong>Scripted demo scenario</strong><span>All metrics, queries, sessions, trends, and interpretations on this page are synthetic examples—not evidence from a connected database.</span></div> : null}
          {error ? <div className="notice" role="alert"><strong>Evidence unavailable</strong><span>{error}</span></div> : null}
          {renderView(view, monitoring, queries, collectorHealth, connections, user, (connection) => setConnections((current) => [...current, connection]), (connection) => setConnections((current) => current.map((item) => item.id === connection.id ? connection : item)), navigate)}
        </main>
      </section>
    </div>
  );
}

function renderView(view: ViewName, monitoring: MonitoringOverview | null, queries: TopQueriesResponse | null, collectorHealth: CollectorTargetHealth[], connections: ConnectionConfig[], user: User, onConnectionCreated: (connection: ConnectionConfig) => void, onConnectionUpdated: (connection: ConnectionConfig) => void, onNavigate: (view: ViewName) => void) {
  if (view === "connections") return <ConnectionsView connections={connections} onCreated={onConnectionCreated} onUpdated={onConnectionUpdated} />;
  if (view === "monitors") return <CustomMonitorsView user={user} />;
  if (view === "users") return <UsersView currentUser={user} />;
  if (view === "storage") return <StorageView />;
  if (view === "system") return <SystemHealthView collectorHealth={collectorHealth} />;
  if (view === "queries" && queries) return <QueryAnalyticsView connections={connections} onNavigate={onNavigate} queries={queries} />;
  if (!monitoring || !queries) return <DashboardSkeleton />;
  if (view === "overview" && user.role === "admin" && connections.length === 0) return <GettingStartedView onNavigate={onNavigate} />;
  const needsMonitoringEvidence = ["overview", "instances", "activity", "waits", "blocking", "resources", "network"].includes(view);
  if (needsMonitoringEvidence && !hasMonitoringEvidence(monitoring)) {
    return <MonitoringUnavailableView connections={connections} monitoring={monitoring} onNavigate={onNavigate} />;
  }
  const availableMonitoring = monitoring as AvailableMonitoringOverview;
  switch (view) {
    case "instances": return <InstancesView monitoring={availableMonitoring} />;
    case "queries": return <QueryAnalyticsView connections={connections} onNavigate={onNavigate} queries={queries} />;
    case "activity": return <ActivityView monitoring={availableMonitoring} />;
    case "waits": return <WaitsView monitoring={availableMonitoring} />;
    case "blocking": return <BlockingView monitoring={availableMonitoring} />;
    case "resources": return <ResourcesView monitoring={availableMonitoring} />;
    case "network": return <NetworkTransferView monitoring={availableMonitoring} />;
    default: return <OverviewView monitoring={availableMonitoring} queries={queries} />;
  }
}

function hasMonitoringEvidence(monitoring: MonitoringOverview): monitoring is AvailableMonitoringOverview {
  return monitoring.summary !== null && !monitoring.evidence.results_may_be_stale && monitoring.evidence.coverage === "complete";
}

function GettingStartedView({ onNavigate }: { onNavigate: (view: ViewName) => void }) {
  return <div className="getting-started"><div className="getting-started-copy"><p className="eyebrow">Get started</p><h2>Connect your first database</h2><p>Blackbear stores the monitoring credential encrypted, tests access without changing database permissions, and starts collection only after you enable it.</p><button className="primary-button" onClick={() => onNavigate("connections")} type="button">Open Connections</button></div><ol aria-label="Database monitoring setup steps"><li className="current"><span>1</span><div><strong>Add connection</strong><small>Enter the MSSQL or PostgreSQL endpoint and monitoring credential.</small></div></li><li><span>2</span><div><strong>Test access</strong><small>Confirm connectivity, version support, and least-privilege evidence.</small></div></li><li><span>3</span><div><strong>Enable collection</strong><small>Start the bounded scheduler explicitly after the test passes.</small></div></li><li><span>4</span><div><strong>Review evidence</strong><small>Open Query Analytics after the first completed source interval.</small></div></li></ol></div>;
}

function MonitoringUnavailableView({ monitoring, connections, onNavigate }: { monitoring: MonitoringOverview; connections: ConnectionConfig[]; onNavigate: (view: ViewName) => void }) {
  const detail = monitoring.evidence.availability === "unsupported"
    ? "Database-wide activity, waits, locks, CPU, and I/O are planned for M3 and are not available in this Preview."
    : monitoring.evidence.as_of
    ? `The latest evidence is ${relativeTime(monitoring.evidence.as_of)} and is not fresh enough to describe current health.`
    : "This collector has not produced monitoring evidence for the selected scope.";
  return <div className="unavailable-state" role="status"><div><strong>Monitoring evidence unavailable</strong><span>{detail} Blackbear will not represent missing evidence as zero or healthy.</span></div><button className="primary-button compact" onClick={() => onNavigate("connections")} type="button">{connections.length ? "Review collection setup" : "Add a database connection"}</button></div>;
}

function PageHeading({ view, capturedAt }: { view: ViewName; capturedAt?: string }) {
  const content: Record<ViewName, [string, string]> = {
    overview: ["Database overview", "Operational health and workload signals across the selected scope."],
    instances: ["Instances & clusters", "Compare deployment health and drill down into discovered databases."],
    queries: ["Query analytics", "Find SQL workloads consuming database time."],
    monitors: ["Custom monitors", "Collect bounded, typed table evidence from PostgreSQL or SQL Server Preview."],
    activity: ["Live activity", "Inspect active and waiting sessions in the current collection window."],
    waits: ["Wait events", "Understand where database time is being spent."],
    blocking: ["Blocking & locks", "Find blocked sessions and the workload holding progress."],
    resources: ["Resources", "Track CPU, memory, cache, throughput, and replication pressure."],
    network: ["Network & Data Transfer", "Track database traffic and the telemetry bytes leaving the Blackbear boundary."],
    connections: ["Connections", "Add database targets and inspect their safe connector configuration."],
    users: ["Users & permissions", "Assign Admin, DBA, or Viewer access and limit accounts to specific projects."],
    storage: ["Storage", "Inspect persistent mounts, telemetry storage, retention, and local outbox limits."],
    system: ["System health", "Collection, storage, authentication, and connector readiness."],
  };
  return (
    <header className="page-heading">
      <div><p className="breadcrumb">Monitor / {content[view][0]}</p><h1>{content[view][0]}</h1><p>{content[view][1]}</p></div>
      <span>Updated {capturedAt ? relativeTime(capturedAt) : "—"}</span>
    </header>
  );
}

function HierarchyBar({ filters }: { filters: Filters }) {
  const levels = [
    ["Project", filters.project],
    ["Environment", filters.environment],
    ["Instance / Cluster", filters.instance],
    ["Database", filters.database],
  ];
  return <div className="hierarchy-bar" aria-label="Selected resource hierarchy"><div className="hierarchy-levels">{levels.map(([label, value], index) => <div key={label}><span>{label}</span><strong>{value ? displayValue(value) : "All"}</strong>{index < levels.length - 1 ? <i>›</i> : null}</div>)}</div><div className="hierarchy-facet"><span>Engine facet</span><strong>{filters.engine ? displayValue(filters.engine) : "All engines"}</strong></div></div>;
}

function OverviewView({ monitoring, queries }: { monitoring: AvailableMonitoringOverview; queries: TopQueriesResponse }) {
  const topWait = [...monitoring.waits].sort((a, b) => b.total_time_ms - a.total_time_ms)[0];
  const blockedSession = monitoring.sessions.find((session) => session.state === "blocked");
  return (
    <div className="dashboard-stack">
      <section className="metric-grid">
        <MetricCard label="Database time" value={formatDuration(monitoring.summary.database_time_ms)} detail="Across selected databases" trend="+12.4%" tone="warning" />
        <MetricCard label="Average CPU" value={`${decimal.format(monitoring.summary.cpu_percent)}%`} detail="Latest collection" trend="+6.8%" tone={monitoring.summary.cpu_percent >= 75 ? "warning" : "good"} />
        <MetricCard label="Active sessions" value={number.format(monitoring.summary.active_sessions)} detail={`${number.format(monitoring.summary.operations_per_second)} ops/s`} trend="+18" tone="neutral" />
        <MetricCard label="Blocked sessions" value={number.format(monitoring.summary.blocked_sessions)} detail="Requires investigation" trend={monitoring.summary.blocked_sessions ? "Open" : "Clear"} tone={monitoring.summary.blocked_sessions ? "danger" : "good"} />
      </section>

      <section className="overview-grid">
        <Panel className="trend-panel" title="Database load" subtitle="Database time over the last hour" action={<span className="legend"><i />DB time</span>}>
          <LineChart points={monitoring.series.map((point) => point.database_time_ms)} labels={monitoring.series.map((point) => point.captured_at)} />
        </Panel>
        <Panel title="Needs attention" subtitle="Signals outside the healthy baseline">
          <div className="attention-list">
            {monitoring.summary.blocked_sessions > 0 ? <AttentionItem tone="danger" title={`${monitoring.summary.blocked_sessions} blocked sessions`} detail={`${blockedSession?.scope.instance_id ?? "Selected scope"} · ${blockedSession?.wait_event ?? "transaction locks"}`} /> : null}
            {monitoring.summary.replication_lag_seconds >= 3 ? <AttentionItem tone="warning" title={`${decimal.format(monitoring.summary.replication_lag_seconds)}s replication lag`} detail="demo-reporting · analytics" /> : null}
            <AttentionItem tone="warning" title={`${topWait.class} is the top wait class`} detail={`${formatDuration(topWait.total_time_ms)} accumulated`} />
          </div>
        </Panel>
      </section>

      <section className="overview-grid lower-grid">
        <Panel title="Wait profile" subtitle="Current database-time composition"><WaitBars waits={monitoring.waits} /></Panel>
        <Panel title="Top workload" subtitle="Highest total execution time">{queries.meta.result_state === "available" || queries.meta.result_state === "no_interval_activity" ? <CompactQueries queries={queries.data.slice(0, 4)} /> : <div className="empty-state">Query evidence: {humanize(queries.meta.result_state)}</div>}</Panel>
      </section>
      <Panel title="Discovered databases" subtitle={`${monitoring.databases.length} database children in the selected instance scope`}><DatabaseTable databases={monitoring.databases} /></Panel>
    </div>
  );
}

function InstancesView({ monitoring }: { monitoring: AvailableMonitoringOverview }) {
  const instances = groupInstances(monitoring.databases);
  return (
    <div className="dashboard-stack">
      <section className="metric-grid three">
        <MetricCard label="Instances / clusters" value={number.format(instances.length)} detail="Deployment-level monitoring targets" tone="neutral" />
        <MetricCard label="Discovered databases" value={number.format(monitoring.databases.length)} detail="Available for database drill-down" tone="neutral" />
        <MetricCard label="Needs attention" value={number.format(instances.filter((instance) => instance.status !== "healthy").length)} detail="Warning or critical deployments" tone={instances.some((instance) => instance.status === "critical") ? "danger" : instances.some((instance) => instance.status === "warning") ? "warning" : "good"} />
      </section>
      <Panel title="Instance inventory" subtitle="Resource health is instance-level; databases are discovered children">
        <div className="table-scroll"><table><thead><tr><th>Instance / cluster</th><th>Status</th><th>Engine</th><th>Databases</th><th>CPU</th><th>Memory</th><th>Sessions</th><th>Throughput</th></tr></thead><tbody>
          {instances.map((instance) => <tr key={`${instance.scope.project_id}:${instance.scope.environment}:${instance.scope.instance_id}`}><td><strong>{instance.scope.instance_id}</strong><small>{displayValue(instance.scope.project_id)} · {instance.scope.environment}</small></td><td><StatusBadge status={instance.status} /></td><td>{displayValue(instance.scope.engine)}</td><td><div className="database-tags">{instance.databases.map((database) => <span key={database}>{database}</span>)}</div></td><td>{decimal.format(instance.cpu_percent)}%</td><td>{decimal.format(instance.memory_percent)}%</td><td>{number.format(instance.active_sessions)}</td><td>{number.format(instance.operations_per_second)} ops/s</td></tr>)}
          {instances.length === 0 ? <tr><td className="empty-state" colSpan={8}>No matching instances.</td></tr> : null}
        </tbody></table></div>
      </Panel>
    </div>
  );
}

function groupInstances(databases: MonitoringOverview["databases"]): InstanceHealth[] {
  return [...databases.reduce((groups, database) => {
    const key = `${database.scope.project_id}:${database.scope.environment}:${database.scope.engine}:${database.scope.instance_id}`;
    const existing = groups.get(key);
    if (existing) {
      existing.databases.push(database.scope.database_name);
      existing.cpu_percent = Math.max(existing.cpu_percent, database.cpu_percent);
      existing.memory_percent = Math.max(existing.memory_percent, database.memory_percent);
      existing.active_sessions += database.active_sessions;
      existing.operations_per_second += database.operations_per_second;
      existing.cache_hit_percent = Math.min(existing.cache_hit_percent, database.cache_hit_percent);
      existing.replication_lag_seconds = Math.max(existing.replication_lag_seconds, database.replication_lag_seconds);
      if (database.status === "critical" || (database.status === "warning" && existing.status === "healthy")) existing.status = database.status;
    } else {
      groups.set(key, {
        scope: database.scope, status: database.status, databases: [database.scope.database_name], cpu_percent: database.cpu_percent,
        memory_percent: database.memory_percent, active_sessions: database.active_sessions, operations_per_second: database.operations_per_second,
        cache_hit_percent: database.cache_hit_percent, replication_lag_seconds: database.replication_lag_seconds,
      });
    }
    return groups;
  }, new Map<string, InstanceHealth>()).values()];
}

function QueryAnalyticsView({ queries, connections, onNavigate }: { queries: TopQueriesResponse; connections: ConnectionConfig[]; onNavigate: (view: ViewName) => void }) {
  const evidenceReady = queries.meta.result_state === "available" || queries.meta.result_state === "partial_available" || queries.meta.result_state === "no_interval_activity";
  if (!evidenceReady) {
    const selectionRequired = queries.meta.result_state === "scope_selection_required";
    return <div className="dashboard-stack"><Panel title={selectionRequired ? "Select one database scope" : "Top queries are not ready yet"} subtitle="No workload number is shown until Blackbear can prove one comparable source interval."><div className="empty-state guided"><strong>{queryEmptyStateTitle(queries.meta.result_state)}</strong><span>{queryEmptyStateDetail(queries.meta.result_state)}</span><small>Evidence state: {humanize(queries.meta.result_state)} · {humanize(queries.meta.overall_availability)} / {humanize(queries.meta.overall_coverage)}</small>{selectionRequired ? <span>Use the Instance and Database filters above. Blackbear does not combine interval totals from different database scopes.</span> : <button className="primary-button compact" onClick={() => onNavigate("connections")} type="button">{connections.length ? "Review collection setup" : "Add a database connection"}</button>}</div><QueryScopeEvidence states={queries.meta.scope_states} /></Panel></div>;
  }
  const rowLimited = queries.meta.scope_states.some((scope) => scope.reason_code === "query_store_row_or_batch_limit");
  const recentWindow = queries.meta.scope_states.some((scope) => scope.reason_code === "query_store_recent_window_bounded");
  const suppressions = [...new Set(queries.meta.scope_states.flatMap((scope) => scope.suppression_reasons ?? []))];
  return (
    <div className="dashboard-stack">
      {queries.meta.result_state === "partial_available" ? <div className="notice evidence-notice" role="status"><strong>Partial query evidence</strong><span>This single-scope ranking covers only the exact source interval Blackbear could verify. {queries.meta.scope_states.reduce((sum, scope) => sum + scope.suppressed_delta_count, 0)} additional series were excluded because their changes could not be proven.</span><small>{rowLimited ? "Coverage detail: source rows or collection batches reached a configured bound; displayed values are subtotals only." : recentWindow ? "Coverage detail: bounded recent interval without a catch-up watermark." : `Coverage detail: ${suppressions.length ? suppressions.map(humanize).join(", ") : "some series could not be verified"}; displayed values are subtotals only.`}</small></div> : null}
      <section className="metric-grid three">
        <MetricCard label="Returned fingerprints" value={number.format(queries.meta.count)} detail="In the displayed ranking" tone="neutral" />
        <MetricCard label="Calls in displayed queries" value={number.format(queries.data.reduce((sum, query) => sum + query.calls, 0))} detail="Not a whole-scope total" tone="neutral" />
        <MetricCard label="Rows in displayed queries" value={number.format(queries.data.reduce((sum, query) => sum + query.rows, 0))} detail="Not a whole-scope total" tone="neutral" />
      </section>
      <Panel title="Top query series" subtitle="One database scope · ranked by total execution duration in the exact interval"><QueryTable queries={queries.data} /></Panel>
      <QueryScopeEvidence states={queries.meta.scope_states} />
    </div>
  );
}

function QueryScopeEvidence({ states }: { states: TopQueriesResponse["meta"]["scope_states"] }) {
  if (!states.length) return null;
  return <section aria-label="Query evidence detail" className="query-evidence-list">{states.map((state) => <div key={scopeKey(state.scope)}><strong>{state.scope.instance_id} / {state.scope.database_name}</strong><span>{humanize(state.availability)} / {humanize(state.coverage)}{state.reason_code ? ` · ${humanize(state.reason_code)}` : ""}</span><small>{state.window_start && state.window_end ? `${new Date(state.window_start).toLocaleString()} → ${new Date(state.window_end).toLocaleString()}` : state.data_as_of ? `Data as of ${new Date(state.data_as_of).toLocaleString()}` : state.collection_as_of ? `Collected ${new Date(state.collection_as_of).toLocaleString()}` : "No verified source interval"}</small></div>)}</section>;
}

function ActivityView({ monitoring }: { monitoring: AvailableMonitoringOverview }) {
  const blocked = monitoring.sessions.filter((session) => session.state === "blocked").length;
  return (
    <div className="dashboard-stack">
      <section className="metric-grid three">
        <MetricCard label="Active sessions" value={number.format(monitoring.summary.active_sessions)} detail="Across monitored databases" tone="neutral" />
        <MetricCard label="Long-running" value={number.format(monitoring.sessions.filter((session) => session.duration_ms > 60_000).length)} detail="Longer than 60 seconds" tone="warning" />
        <MetricCard label="Blocked" value={number.format(blocked)} detail="Waiting on locks" tone={blocked ? "danger" : "good"} />
      </section>
      <Panel title="Current sessions" subtitle="Longest-running activity first"><SessionTable sessions={monitoring.sessions} /></Panel>
    </div>
  );
}

function WaitsView({ monitoring }: { monitoring: AvailableMonitoringOverview }) {
  const total = monitoring.waits.reduce((sum, wait) => sum + wait.total_time_ms, 0);
  return (
    <div className="overview-grid waits-layout">
      <Panel title="Wait time by class" subtitle={`${formatDuration(total)} accumulated in the current window`}><WaitBars waits={monitoring.waits} large /></Panel>
      <Panel title="DBA interpretation" subtitle="Investigation cues from the current profile">
        <div className="insight-list">
          <AttentionItem tone="warning" title="I/O pressure is elevated" detail="Review scans, cache misses, and storage latency." />
          <AttentionItem tone="danger" title="Lock waits are present" detail="Trace blockers before terminating any session." />
          <AttentionItem tone="neutral" title="CPU remains below saturation" detail="Workload shape is more constrained by waits than compute." />
        </div>
      </Panel>
    </div>
  );
}

function BlockingView({ monitoring }: { monitoring: AvailableMonitoringOverview }) {
  const blocked = monitoring.sessions.filter((session) => session.state === "blocked");
  return (
    <div className="dashboard-stack">
      <div className={`incident-banner ${blocked.length ? "danger" : "healthy"}`}><NavIcon name="link" /><div><strong>{blocked.length ? `${blocked.length} sessions are blocked` : "No blocking detected"}</strong><span>{blocked.length ? "Investigate the blocker and transaction boundary before taking action." : "The current collection window has no lock contention."}</span></div></div>
      <Panel title="Blocked sessions" subtitle="Ordered by wait duration"><SessionTable sessions={blocked} /></Panel>
    </div>
  );
}

function ResourcesView({ monitoring }: { monitoring: AvailableMonitoringOverview }) {
  const instances = groupInstances(monitoring.databases);
  return (
    <div className="resource-grid">
      {instances.map((instance) => (
        <article className="resource-card" key={`${instance.scope.project_id}:${instance.scope.environment}:${instance.scope.instance_id}`}>
          <div className="resource-heading"><span className={`status-dot ${instance.status}`} /><div><strong>{instance.scope.instance_id}</strong><span>{displayValue(instance.scope.engine)} · {instance.scope.environment} · {instance.databases.length} database{instance.databases.length === 1 ? "" : "s"}</span></div><StatusBadge status={instance.status} /></div>
          <Gauge label="CPU" value={instance.cpu_percent} />
          <Gauge label="Memory" value={instance.memory_percent} />
          <Gauge label="Lowest DB cache hit" value={instance.cache_hit_percent} good />
          <dl><div><dt>Throughput</dt><dd>{number.format(instance.operations_per_second)} ops/s</dd></div><div><dt>Max replication lag</dt><dd>{decimal.format(instance.replication_lag_seconds)}s</dd></div></dl>
        </article>
      ))}
    </div>
  );
}

function NetworkTransferView({ monitoring }: { monitoring: AvailableMonitoringOverview }) {
  const secondsInThirtyDays = 30 * 24 * 60 * 60;
  const projectedTelemetryBytes = monitoring.summary.telemetry_egress_bytes_per_second * secondsInThirtyDays;
  const egressBudgetBytes = Math.max(groupInstances(monitoring.databases).length, 1) * 3_000_000_000;
  const budgetUsed = Math.min((projectedTelemetryBytes / egressBudgetBytes) * 100, 100);
  const compressionRatio = monitoring.summary.telemetry_egress_bytes_per_second > 0
    ? monitoring.summary.telemetry_raw_bytes_per_second / monitoring.summary.telemetry_egress_bytes_per_second
    : 1;

  return (
    <div className="dashboard-stack">
      <section className="metric-grid">
        <MetricCard label="Database ingress" value={formatByteRate(monitoring.summary.database_ingress_bytes_per_second)} detail="Clients → selected databases" trend="Workload" tone="neutral" />
        <MetricCard label="Database egress" value={formatByteRate(monitoring.summary.database_egress_bytes_per_second)} detail="Selected databases → clients" trend="Workload" tone="neutral" />
        <MetricCard label="Telemetry egress" value={formatByteRate(monitoring.summary.telemetry_egress_bytes_per_second)} detail="Compressed Node → Hub wire rate" trend={`${decimal.format(compressionRatio)}× smaller`} tone="good" />
        <MetricCard label="30-day projection" value={formatBytes(projectedTelemetryBytes)} detail={`${decimal.format(budgetUsed)}% of ${formatBytes(egressBudgetBytes)} scope budget`} trend={budgetUsed >= 80 ? "Near budget" : "Within budget"} tone={budgetUsed >= 80 ? "warning" : "good"} />
      </section>

      <section className="transfer-layout">
        <Panel className="transfer-trend-panel" title="Transfer rate" subtitle="Database workload and Blackbear wire egress over the last hour" action={<span className="transfer-legend"><i className="ingress" />DB in<i className="egress" />DB out<i className="telemetry" />Telemetry</span>}>
          <TransferChart series={monitoring.series} />
        </Panel>
        <Panel title="Telemetry egress budget" subtitle="Provisional 3 GB per monitored instance / 30 days">
          <div className="egress-budget">
            <div className="budget-ring" style={{ "--budget": `${budgetUsed * 3.6}deg` } as CSSProperties}><strong>{decimal.format(budgetUsed)}%</strong><span>projected</span></div>
            <div className="budget-copy"><strong>{formatBytes(projectedTelemetryBytes)} projected</strong><span>{formatBytes(Math.max(egressBudgetBytes - projectedTelemetryBytes, 0))} remaining in the selected scope</span><small>Wire bytes after compression · manual exports excluded</small></div>
          </div>
          <div className="transfer-facts">
            <div><span>Raw telemetry</span><strong>{formatByteRate(monitoring.summary.telemetry_raw_bytes_per_second)}</strong></div>
            <div><span>Compression</span><strong>{decimal.format(compressionRatio)}×</strong></div>
            <div><span>Cost model</span><strong>Not configured</strong></div>
          </div>
        </Panel>
      </section>

      <Panel title="Transfer boundary" subtitle="Where bytes move and which traffic may become billable">
        <div className="transfer-boundary">
          <div><i className="database" /><span><strong>Database workload</strong><small>{formatByteRate(monitoring.summary.database_egress_bytes_per_second)} outbound to applications</small></span><b>Observed</b></div>
          <em>→</em>
          <div><i className="node" /><span><strong>Blackbear Node</strong><small>Normalize, redact, aggregate, and batch locally</small></span><b>Local</b></div>
          <em>→</em>
          <div><i className="hub" /><span><strong>Hub / remote storage</strong><small>{formatByteRate(monitoring.summary.telemetry_egress_bytes_per_second)} crosses the telemetry boundary</small></span><b>Metered</b></div>
        </div>
      </Panel>

      <Panel title="Top transfer sources" subtitle="Latest rate and projected telemetry egress by database">
        <TransferTable databases={monitoring.databases} />
      </Panel>
    </div>
  );
}

function TransferChart({ series }: { series: MonitoringOverview["series"] }) {
  const sets = [
    series.map((point) => point.database_ingress_bytes_per_second),
    series.map((point) => point.database_egress_bytes_per_second),
    series.map((point) => point.telemetry_egress_bytes_per_second),
  ];
  const max = Math.max(...sets.flat(), 1);
  const coordinates = (points: number[]) => points.map((value, index) => `${(index / Math.max(points.length - 1, 1)) * 600},${170 - (value / max) * 140}`).join(" ");
  return (
    <div className="transfer-chart">
      <svg viewBox="0 0 600 180" preserveAspectRatio="none" role="img" aria-label="Network and telemetry transfer rate trend">
        <g className="chart-grid"><line x1="0" y1="40" x2="600" y2="40" /><line x1="0" y1="100" x2="600" y2="100" /><line x1="0" y1="160" x2="600" y2="160" /></g>
        <polyline className="ingress" points={coordinates(sets[0])} />
        <polyline className="egress" points={coordinates(sets[1])} />
        <polyline className="telemetry" points={coordinates(sets[2])} />
      </svg>
      <div className="chart-axis"><span>{series[0] ? timeLabel(series[0].captured_at) : "—"}</span><span>Peak {formatByteRate(max)}</span><span>{series.at(-1) ? timeLabel(series.at(-1)!.captured_at) : "—"}</span></div>
    </div>
  );
}

function TransferTable({ databases }: { databases: MonitoringOverview["databases"] }) {
  const secondsInThirtyDays = 30 * 24 * 60 * 60;
  const sorted = [...databases].sort((left, right) => right.database_egress_bytes_per_second - left.database_egress_bytes_per_second);
  return (
    <div className="table-scroll"><table><thead><tr><th>Database</th><th>DB ingress</th><th>DB egress</th><th>Telemetry wire</th><th>Compression</th><th>30-day telemetry</th></tr></thead><tbody>
      {sorted.map((database) => {
        const ratio = database.telemetry_egress_bytes_per_second > 0 ? database.telemetry_raw_bytes_per_second / database.telemetry_egress_bytes_per_second : 1;
        return <tr key={scopeKey(database.scope)}><td><strong>{database.scope.database_name}</strong><small>{database.scope.instance_id} · {displayValue(database.scope.engine)} · {database.scope.environment}</small></td><td>{formatByteRate(database.database_ingress_bytes_per_second)}</td><td>{formatByteRate(database.database_egress_bytes_per_second)}</td><td>{formatByteRate(database.telemetry_egress_bytes_per_second)}</td><td>{decimal.format(ratio)}×</td><td>{formatBytes(database.telemetry_egress_bytes_per_second * secondsInThirtyDays)}</td></tr>;
      })}
    </tbody></table></div>
  );
}

function ConnectionsView({ connections, onCreated, onUpdated }: { connections: ConnectionConfig[]; onCreated: (connection: ConnectionConfig) => void; onUpdated: (connection: ConnectionConfig) => void }) {
  const [adding, setAdding] = useState(false);
  const [selected, setSelected] = useState<ConnectionConfig | null>(null);
  return (
    <div className="dashboard-stack">
      <section className="connections-toolbar">
        <div><strong>Configured instances</strong><span>{connections.length} instance / cluster connections across {unique(connections.map((connection) => connection.project_id)).length} projects</span></div>
        <button className="primary-button compact" onClick={() => setAdding(true)} type="button">＋ Add connection</button>
      </section>
      <div className="connection-grid">
        {connections.map((connection) => (
          <article className="connection-card" key={connection.id}>
            <header><span className={`engine-mark ${connection.engine}`}>{engineInitial(connection.engine)}</span><div><strong>{connection.name}</strong><small>{displayValue(connection.engine)} · {connection.environment}</small></div><StatusBadge status={connectionStatusTone(connection.status)} label={connection.status} /></header>
            <div className="connection-path"><span>{displayValue(connection.project_id)}</span><i>›</i><span>{connection.environment}</span><i>›</i><span>{connection.instance_id}</span></div>
            <dl><div><dt>Endpoint</dt><dd>{connection.host}:{connection.port}</dd></div><div><dt>Bootstrap database</dt><dd>{connection.bootstrap_database}</dd></div><div><dt>Identity</dt><dd>{connection.username}</dd></div><div><dt>Last check</dt><dd>{connection.last_checked_at ? relativeTime(connection.last_checked_at) : "Not checked"}</dd></div></dl>
            <footer><span>{connection.credential_mode === "encrypted_v1" ? "Credential encrypted at rest" : connection.credential_mode === "legacy_env" ? "Legacy external credential" : connection.credential_configured ? "Credential configured" : "Credential missing"}</span><button onClick={() => setSelected(connection)} type="button">{["pending", "tested"].includes(connection.status) ? "Continue setup" : "Show config"}</button></footer>
          </article>
        ))}
      </div>
      {adding ? <AddConnectionDialog onClose={() => setAdding(false)} onCreated={(connection) => { onCreated(connection); setAdding(false); setSelected(connection); }} /> : null}
      {selected ? <ConnectionConfigDialog connection={selected} onClose={() => setSelected(null)} onUpdated={(connection) => { setSelected(connection); onUpdated(connection); }} /> : null}
    </div>
  );
}

function CustomMonitorsView({ user }: { user: User }) {
  const [monitors, setMonitors] = useState<CustomMonitor[]>([]);
  const [targets, setTargets] = useState<CustomMonitorTarget[]>([]);
  const [adding, setAdding] = useState(false);
  const [selected, setSelected] = useState<CustomMonitor | null>(null);
  const [error, setError] = useState<string | null>(null);
  const canManage = user.role === "admin" || user.role === "dba";
  useEffect(() => {
    void Promise.all([
      requestJson<{ data: CustomMonitor[] }>("/api/v1/custom-monitors"),
      requestJson<{ data: CustomMonitorTarget[] }>("/api/v1/custom-monitors/targets"),
    ]).then(([monitorResult, targetResult]) => {
      setMonitors(monitorResult.data); setTargets(targetResult.data);
    }).catch((reason) => setError(reason instanceof Error ? reason.message : "Unable to load custom monitors"));
  }, []);
  const replace = (monitor: CustomMonitor) => {
    setMonitors((current) => current.map((item) => item.id === monitor.id ? monitor : item));
    setSelected(monitor);
  };
  return <div className="dashboard-stack">
    <section className="connections-toolbar"><div><strong>Compiled custom monitors</strong><span>{monitors.length} configured · PostgreSQL + constrained SQL Server Preview · up to 8 per database · minimum interval 5 minutes</span></div>{canManage ? <button className="primary-button compact" disabled={targets.length === 0 || targets.every((target) => monitors.filter((monitor) => monitor.connection_id === target.id).length >= 8)} onClick={() => setAdding(true)} type="button">＋ Add monitor</button> : null}</section>
    <div className="notice monitor-safety" role="status"><strong>Compiled and bounded</strong><span>Choose count, exact integer sum, latest-record age, expected-count shortfall, or fixed-bucket status distribution. Blackbear never accepts arbitrary SQL, grants privileges, or labels unavailable evidence as zero.</span></div>
    {error ? <div className="notice" role="alert"><strong>Custom monitors unavailable</strong><span>{error}</span></div> : null}
    {monitors.length === 0 && !error ? <Panel title="No custom monitors" subtitle={canManage ? "Add one after creating a dedicated least-privilege PostgreSQL or SQL Server credential." : "No monitor is configured for your authorized database scope."}><div className="empty-state"><strong>No count history yet</strong><span>Test and explicitly enable a monitor before scheduled collection begins.</span></div></Panel> : null}
    <div className="connection-grid">
      {monitors.map((monitor) => <article className="connection-card monitor-card" key={monitor.id}>
        <header><span className={`engine-mark ${targets.find((target) => target.id === monitor.connection_id)?.engine ?? "postgresql"}`}>{monitorTemplateMark(monitor)}</span><div><strong>{monitor.name}</strong><small>{monitorTemplateLabel(monitor)} · {monitor.schema_name}.{monitor.table_name}</small></div><StatusBadge status={monitorStatusTone(monitor.status)} label={monitor.status} /></header>
        <div className="connection-path"><span>{displayValue(monitor.project_id)}</span><i>›</i><span>{monitor.time_column}</span></div>
        <dl><div><dt>Window and cadence</dt><dd>{formatDuration(monitor.interval_seconds * 1000)}</dd></div><div><dt>Threshold</dt><dd>{monitorThresholdLabel(monitor)}</dd></div><div><dt>Last check</dt><dd>{monitor.last_checked_at ? relativeTime(monitor.last_checked_at) : "Not checked"}</dd></div><div><dt>Next run</dt><dd>{monitor.next_run_at ? relativeTime(monitor.next_run_at) : "Not scheduled"}</dd></div></dl>
        <footer><span>Revision {monitor.revision} · generation {monitor.schedule_generation}</span><button onClick={() => setSelected(monitor)} type="button">View evidence</button></footer>
      </article>)}
    </div>
    {adding ? <AddCustomMonitorDialog targets={targets.filter((target) => monitors.filter((monitor) => monitor.connection_id === target.id).length < 8)} onClose={() => setAdding(false)} onCreated={(monitor) => { setMonitors((current) => [...current, monitor]); setAdding(false); setSelected(monitor); }} /> : null}
    {selected ? <CustomMonitorDialog canManage={canManage} monitor={selected} onClose={() => setSelected(null)} onUpdated={replace} /> : null}
  </div>;
}

function AddCustomMonitorDialog({ targets, onClose, onCreated }: { targets: CustomMonitorTarget[]; onClose: () => void; onCreated: (monitor: CustomMonitor) => void }) {
  const [connectionId, setConnectionId] = useState(targets[0]?.id ?? "");
  const initialEngine = targets[0]?.engine ?? "postgresql"; const [name, setName] = useState(""); const [schemaName, setSchemaName] = useState(initialEngine === "mssql" ? "dbo" : "public"); const [tableName, setTableName] = useState(""); const [timeColumn, setTimeColumn] = useState("created_at");
  const [template, setTemplate] = useState<CustomMonitorDefinition["type"]>("windowed_count"); const [valueColumn, setValueColumn] = useState("amount_cents"); const [unit, setUnit] = useState("count");
  const [expectedMinimumCount, setExpectedMinimumCount] = useState(1); const [statusColumn, setStatusColumn] = useState("status"); const [statusCategories, setStatusCategories] = useState("ok=ok, failed=failed"); const [thresholdBucket, setThresholdBucket] = useState("other");
  const [intervalSeconds, setIntervalSeconds] = useState(300); const [thresholdEnabled, setThresholdEnabled] = useState(false); const [comparison, setComparison] = useState<CountComparison>("greater_than"); const [thresholdValue, setThresholdValue] = useState("0");
  const [username, setUsername] = useState("blackbear_custom_monitor"); const [password, setPassword] = useState(""); const [working, setWorking] = useState(false); const [error, setError] = useState<string | null>(null); const selectedTarget = targets.find((target) => target.id === connectionId); const isMssql = selectedTarget?.engine === "mssql";
  async function submit(event: FormEvent) {
    event.preventDefault(); setWorking(true); setError(null);
    try {
      const categories = statusCategories.split(",").map((entry) => entry.trim()).filter(Boolean).map((entry) => { const [id, ...value] = entry.split("="); return { id: id.trim(), value: value.join("=").trim() }; });
      const definition: CustomMonitorDefinition = template === "windowed_sum" ? { type: "windowed_sum", value_column: valueColumn, unit }
        : template === "latest_record_age" ? { type: "latest_record_age" }
        : template === "windowed_missing_records" ? { type: "windowed_missing_records", expected_minimum_count: expectedMinimumCount }
        : template === "windowed_status_distribution" ? { type: "windowed_status_distribution", status_column: statusColumn, categories }
        : { type: "windowed_count" };
      const threshold: CustomMonitorThreshold | null = !thresholdEnabled ? null
        : template === "windowed_sum" ? { target: "sum", comparison, value: thresholdValue, unit }
        : template === "latest_record_age" ? { target: "age_seconds", comparison, value_seconds: Number(thresholdValue) }
        : template === "windowed_missing_records" ? { target: "missing_count", comparison, value: Number(thresholdValue) }
        : template === "windowed_status_distribution" ? { target: "status_count", comparison, bucket_id: thresholdBucket, value: Number(thresholdValue) }
        : { comparison, value: Number(thresholdValue) };
      const monitor = await requestJson<CustomMonitor>("/api/v1/custom-monitors", { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify({ connection_id: connectionId, name, schema_name: schemaName, table_name: tableName, time_column: timeColumn, definition, interval_seconds: intervalSeconds, threshold, credential_username: username, credential_password: password }) });
      onCreated(monitor);
    } catch (reason) { setError(reason instanceof Error ? reason.message : "Unable to add custom monitor"); } finally { setPassword(""); setWorking(false); }
  }
  return <Modal title="Add compiled monitor" subtitle={`Bind one fixed, bounded template to a ${isMssql ? "constrained SQL Server" : "PostgreSQL"} table.`} onClose={onClose}>
    <form className="connection-form" onSubmit={submit}>
      <label>Database target<select required value={connectionId} onChange={(event) => { const next = targets.find((target) => target.id === event.target.value); setConnectionId(event.target.value); setSchemaName(next?.engine === "mssql" ? "dbo" : "public"); }}>{targets.map((target) => <option key={target.id} value={target.id}>{target.project_id} · {target.name} · {target.engine === "mssql" ? "SQL Server" : "PostgreSQL"} · {target.database_name}</option>)}</select><small>Up to 8 monitors with separate least-privilege credentials are allowed per database.</small></label>
      <div className="form-grid"><label>Template<select value={template} onChange={(event) => { const next = event.target.value as CustomMonitorDefinition["type"]; setTemplate(next); if (next === "windowed_sum" && unit === "count") setUnit("units"); }}><option value="windowed_count">Windowed count</option><option value="windowed_sum">Windowed integer sum</option><option value="latest_record_age">Latest-record age</option><option value="windowed_missing_records">Expected-record shortfall</option><option value="windowed_status_distribution">Bounded status distribution</option></select></label><label>Monitor name<input autoFocus maxLength={128} required value={name} onChange={(event) => setName(event.target.value)} placeholder="Recent orders" /></label></div>
      <label>UTC window and cadence (seconds)<input min={300} max={86400} required type="number" value={intervalSeconds} onChange={(event) => setIntervalSeconds(Number(event.target.value))} /><small>Reads the last completed aligned window, not a rolling lookback.</small></label>
      <div className="form-grid"><label>Schema<input maxLength={63} required value={schemaName} onChange={(event) => setSchemaName(event.target.value)} /></label><label>Table<input maxLength={63} required value={tableName} onChange={(event) => setTableName(event.target.value)} placeholder="orders" /></label></div>
      <label>Indexed time column<input maxLength={63} required value={timeColumn} onChange={(event) => setTimeColumn(event.target.value)} /><small>{isMssql ? "Must be NOT NULL datetimeoffset and lead a covering nonclustered rowstore index; ALLOW_SNAPSHOT_ISOLATION must already be enabled." : "Must be NOT NULL timestamptz and the leading column of a valid btree index."}</small></label>
      {template === "windowed_sum" ? <div className="form-grid"><label>Covered integer value column<input maxLength={63} required value={valueColumn} onChange={(event) => setValueColumn(event.target.value)} /><small>{isMssql ? "NOT NULL tinyint/smallint/int; the time index must include this column." : "NOT NULL smallint/integer; the time index must include this column."}</small></label><label>Unit<input maxLength={32} required value={unit} onChange={(event) => setUnit(event.target.value)} placeholder="cents" /><small>Stored with every exact sum.</small></label></div> : null}
      {template === "windowed_missing_records" ? <label>Expected minimum records per completed window<input min={1} max={Number.MAX_SAFE_INTEGER} required step={1} type="number" value={expectedMinimumCount} onChange={(event) => setExpectedMinimumCount(Number(event.target.value))} /><small>Shortfall is max(expected − observed, 0); this does not infer sequence gaps.</small></label> : null}
      {template === "windowed_status_distribution" ? <><label>Covered status column<input maxLength={63} required value={statusColumn} onChange={(event) => setStatusColumn(event.target.value)} /><small>{isMssql ? "NOT NULL bounded nvarchar; the time index must include this column." : "NOT NULL text/varchar; the time index must include this column."}</small></label><label>Fixed buckets (id=value, comma separated)<input required value={statusCategories} onChange={(event) => setStatusCategories(event.target.value)} placeholder="paid=paid, failed=failed" /><small>1–16 binary exact-match buckets. Unconfigured values are counted only as other.</small></label></> : null}
      <label className="check-field"><input checked={thresholdEnabled} onChange={(event) => setThresholdEnabled(event.target.checked)} type="checkbox" /><span>Evaluate a typed threshold</span></label>
      {thresholdEnabled ? <div className="form-grid"><label>Comparison<select value={comparison} onChange={(event) => setComparison(event.target.value as CountComparison)}>{["greater_than", "greater_than_or_equal", "less_than", "less_than_or_equal", "equal", "not_equal"].map((value) => <option key={value} value={value}>{humanize(value)}</option>)}</select></label>{template === "windowed_status_distribution" ? <label>Bucket ID<input required value={thresholdBucket} onChange={(event) => setThresholdBucket(event.target.value)} /><small>Use a configured ID or other.</small></label> : <label>{template === "latest_record_age" ? "Age seconds" : "Value"}<input min={template === "windowed_sum" ? undefined : 0} required step={1} type="number" value={thresholdValue} onChange={(event) => setThresholdValue(event.target.value)} /></label>}</div> : null}
      {thresholdEnabled && template === "windowed_status_distribution" ? <label>Bucket count threshold<input min={0} required step={1} type="number" value={thresholdValue} onChange={(event) => setThresholdValue(event.target.value)} /></label> : null}
      <div className="form-grid"><label>Dedicated {isMssql ? "SQL login/user" : "PostgreSQL role"}<input autoComplete="username" maxLength={63} required value={username} onChange={(event) => setUsername(event.target.value)} /></label><label>Database password<input autoComplete="new-password" maxLength={16384} required type="password" value={password} onChange={(event) => setPassword(event.target.value)} /><small>Encrypted before it is written to the control store and never returned by the API.</small></label></div>
      <div className="config-safety"><StatusBadge status="unknown" label="No grants performed" /><span>Blackbear validates the role and existing column grant. It does not create roles, grant permissions, or change database settings.</span></div>
      {error ? <p className="form-error" role="alert">{error}</p> : null}<div className="modal-actions"><button onClick={onClose} type="button">Cancel</button><button className="primary-button" disabled={working || !connectionId} type="submit">{working ? "Adding…" : "Add monitor"}</button></div>
    </form>
  </Modal>;
}

function CustomMonitorDialog({ monitor, canManage, onClose, onUpdated }: { monitor: CustomMonitor; canManage: boolean; onClose: () => void; onUpdated: (monitor: CustomMonitor) => void }) {
  const [current, setCurrent] = useState(monitor); const [working, setWorking] = useState(false); const [error, setError] = useState<string | null>(null);
  const [credentialUsername, setCredentialUsername] = useState(""); const [credentialPassword, setCredentialPassword] = useState("");
  const history = useEvidencePoll(`runs:${current.id}`, async (signal) => {
    const result = await requestJson<{ captured_at: string; data: CustomMonitorRun[] }>(`/api/v1/custom-monitors/${current.id}/runs?limit=20`, { signal });
    return { data: result.data, generatedAt: result.captured_at, freshUntil: new Date(Date.parse(result.captured_at) + 30_000).toISOString() };
  });
  const runs = history.data ?? [];
  const loadRuns = () => history.refresh();
  async function testMonitor() {
    setWorking(true); setError(null);
    try { const result = await requestJson<{ monitor: CustomMonitor; run: CustomMonitorRun; eligible_for_enable: boolean }>(`/api/v1/custom-monitors/${current.id}/test`, { method: "POST" }); setCurrent(result.monitor); onUpdated(result.monitor); await loadRuns(); }
    catch (reason) { setError(reason instanceof Error ? reason.message : "Custom monitor test failed"); void loadRuns(); } finally { setWorking(false); }
  }
  async function setEnabled(enabled: boolean) {
    setWorking(true); setError(null);
    try { const updated = await requestJson<CustomMonitor>(`/api/v1/custom-monitors/${current.id}/enabled`, { method: "PUT", headers: { "Content-Type": "application/json" }, body: JSON.stringify({ enabled, expected_revision: current.revision }) }); setCurrent(updated); onUpdated(updated); }
    catch (reason) { setError(reason instanceof Error ? reason.message : "Unable to update monitor state"); } finally { setWorking(false); }
  }
  async function rotateCredential() {
    setWorking(true); setError(null);
    try {
      const updated = await requestJson<CustomMonitor>(`/api/v1/custom-monitors/${current.id}/credential`, { method: "PUT", headers: { "Content-Type": "application/json" }, body: JSON.stringify({ expected_revision: current.revision, credential_username: credentialUsername, credential_password: credentialPassword }) });
      setCurrent(updated); onUpdated(updated); setCredentialUsername("");
    } catch (reason) { setError(reason instanceof Error ? reason.message : "Unable to replace credential"); } finally { setCredentialPassword(""); setWorking(false); }
  }
  async function deleteCredential() {
    if (!window.confirm("Remove this stored credential and stop the monitor? Database users and grants are not changed.")) return;
    setWorking(true); setError(null);
    try {
      const updated = await requestJson<CustomMonitor>(`/api/v1/custom-monitors/${current.id}/credential`, { method: "DELETE", headers: { "Content-Type": "application/json" }, body: JSON.stringify({ expected_revision: current.revision }) });
      setCurrent(updated); onUpdated(updated); setCredentialUsername(""); setCredentialPassword("");
    } catch (reason) { setError(reason instanceof Error ? reason.message : "Unable to remove credential"); } finally { setWorking(false); }
  }
  const enabled = current.status === "enabled";
  return <Modal title={current.name} subtitle={`${current.schema_name}.${current.table_name} · ${current.time_column}`} onClose={onClose}>
    <div className="monitor-summary"><div><span>Configuration state</span><StatusBadge status={monitorStatusTone(current.status)} label={current.status} /></div><div><span>{monitorTemplateLabel(current)}</span><strong>{formatDuration(current.interval_seconds * 1000)}</strong></div><div><span>Threshold</span><strong>{monitorThresholdLabel(current)}</strong></div></div>
    {canManage ? <div className="credential-manager"><strong>Replace stored database credential</strong><span>Rotation stops this monitor and requires a fresh Test and Enable. Blackbear never changes the database login or grants.</span><div className="form-grid"><label>Dedicated database username<input autoComplete="username" maxLength={63} value={credentialUsername} onChange={(event) => setCredentialUsername(event.target.value)} /></label><label>New database password<input autoComplete="new-password" maxLength={16384} type="password" value={credentialPassword} onChange={(event) => setCredentialPassword(event.target.value)} /></label></div><div className="modal-actions"><button disabled={working} onClick={() => void deleteCredential()} type="button">Remove stored credential</button><button disabled={working || !credentialUsername || !credentialPassword} onClick={() => void rotateCredential()} type="button">Replace credential</button></div></div> : null}
    {error ? <p className="form-error" role="alert">{error}</p> : null}
    {history.error ? <p className="form-error" role="alert">History refresh failed; current evidence is unknown.</p> : null}
    <div className="table-scroll monitor-history"><table><thead><tr><th>Completed</th><th>Result</th><th>Threshold</th><th>Evidence scope</th><th>Evidence</th></tr></thead><tbody>{runs.map((run, index) => <tr key={run.run_id}><td title={run.completed_at}>{relativeTime(run.completed_at)}<small>{humanize(run.run_kind)} · {new Date(run.completed_at).toLocaleString(undefined, { timeZoneName: "short" })}</small>{run.missed_intervals > 0 ? <small>{number.format(run.missed_intervals)} scheduled windows missed before this run</small> : null}</td><td><strong>{monitorRunValue(run)}</strong><small>{run.database_operation_duration_ms === null ? "No database duration" : `${run.database_operation_duration_ms} ms`}</small></td><td>{thresholdStateLabel(run.threshold_state_at_collection, run, false)}<small>At collection{index === 0 ? ` · Current: ${thresholdStateLabel(run.current_threshold_state, run, true, history.serverNow, history.current, current.threshold)}` : ""}</small></td><td>{monitorRunScope(run)}</td><td><StatusBadge status={evidenceTone(run.availability, run.coverage)} label={run.availability === "available" && run.coverage === "complete" ? "Available at collection" : run.availability} />{run.reason_code ? <small>{humanize(run.reason_code)}</small> : null}</td></tr>)}</tbody></table>{runs.length === 0 && !history.error ? <div className="empty-state"><strong>No evidence yet</strong><span>Run a test before enabling scheduled collection.</span></div> : null}</div>
    {canManage ? <div className="modal-actions"><button onClick={onClose} type="button">Done</button>{enabled ? <button disabled={working} onClick={() => void setEnabled(false)} type="button">Disable monitor</button> : <><button disabled={working} onClick={() => void testMonitor()} type="button">{working ? "Testing…" : "Test monitor"}</button><button className="primary-button" disabled={working || current.status !== "tested"} onClick={() => void setEnabled(true)} type="button">Enable monitor</button></>}</div> : null}
  </Modal>;
}

function monitorTemplateLabel(monitor: CustomMonitor) {
  if (monitor.definition.type === "windowed_sum") return `Windowed sum · ${monitor.definition.value_column}`;
  if (monitor.definition.type === "latest_record_age") return "Latest-record age";
  if (monitor.definition.type === "windowed_missing_records") return `Expected-record shortfall · minimum ${number.format(monitor.definition.expected_minimum_count)}`;
  if (monitor.definition.type === "windowed_status_distribution") return `Status distribution · ${monitor.definition.status_column}`;
  return "Windowed count";
}
function monitorTemplateMark(monitor: CustomMonitor) {
  if (monitor.definition.type === "windowed_sum") return "Σ";
  if (monitor.definition.type === "latest_record_age") return "AGE";
  if (monitor.definition.type === "windowed_missing_records") return "MISS";
  if (monitor.definition.type === "windowed_status_distribution") return "STS";
  return "CT";
}
function monitorThresholdLabel(monitor: CustomMonitor) {
  if (!monitor.threshold) return "Not configured";
  const value = "value_seconds" in monitor.threshold ? `${number.format(monitor.threshold.value_seconds)} seconds`
    : "bucket_id" in monitor.threshold ? `${monitor.threshold.bucket_id}: ${number.format(monitor.threshold.value)}`
    : "target" in monitor.threshold ? `${monitor.threshold.value} ${monitor.definition.type === "windowed_sum" ? monitor.definition.unit : ""}`.trim()
    : number.format(monitor.threshold.value);
  return `${humanize(monitor.threshold.comparison)} ${value}`;
}
function monitorRunValue(run: CustomMonitorRun) {
  if (run.availability !== "available" || run.coverage !== "complete") return "—";
  if (run.measurement?.type === "windowed_sum") return run.measurement.sum === null ? `Empty window · 0 rows` : `${run.measurement.sum} ${run.measurement.unit} · ${number.format(run.measurement.population_count)} rows`;
  if (run.measurement?.type === "latest_record_age") return run.measurement.age_seconds_at_source === null ? "Empty table · no latest record" : `${formatDuration(run.measurement.age_seconds_at_source * 1000)} at collection`;
  if (run.measurement?.type === "windowed_missing_records") return `${number.format(run.measurement.missing_count)} short · ${number.format(run.measurement.observed_count)}/${number.format(run.measurement.expected_minimum_count)} observed`;
  if (run.measurement?.type === "windowed_status_distribution") return `${run.measurement.buckets.map((bucket) => `${bucket.id} ${number.format(bucket.count)}`).join(" · ")} · other ${number.format(run.measurement.other_count)} · total ${number.format(run.measurement.total_count)}`;
  if (run.measurement?.type === "windowed_count") return number.format(run.measurement.count);
  return run.count === null || run.count === undefined ? "—" : number.format(run.count);
}
function monitorRunScope(run: CustomMonitorRun) {
  if (run.measurement?.type === "latest_record_age" && run.source_as_of) return <>{new Date(run.source_as_of).toLocaleString(undefined, { timeZoneName: "short" })}<small>Point-in-time source snapshot</small></>;
  if (run.window_start && run.window_end) return <>{timeLabel(run.window_start)}–{timeLabel(run.window_end)}<small>{new Date(run.window_start).toLocaleDateString()} · exact UTC window</small></>;
  return <>—<small>No complete evidence scope</small></>;
}
function monitorStatusTone(status: string): "healthy" | "warning" | "critical" | "unknown" { return status === "pending" ? "warning" : status === "enabled" || status === "tested" || status === "disabled" ? "unknown" : "critical"; }
function evidenceTone(availability: string, coverage: string): "healthy" | "warning" | "critical" | "unknown" { return availability === "available" && coverage === "complete" ? "unknown" : availability === "restricted" ? "warning" : "critical"; }
function thresholdStateLabel(state: CustomMonitorRun["current_threshold_state"], run: CustomMonitorRun, current: boolean, now = Date.now(), revalidated = true, threshold?: CustomMonitorThreshold | null) {
  if (current) {
    if (!revalidated) return "Unknown · revalidation required";
    const expiry = Date.parse(run.fresh_until ?? "");
    if (!Number.isFinite(expiry) || now >= expiry) return "Unknown · stale";
    if (run.availability !== "available" || run.coverage !== "complete") return "Unknown · unavailable";
  }
  if (current && (state === "within_configured_threshold" || state === "breached") && run.measurement?.type === "latest_record_age" && run.measurement.latest_record_at && threshold && "target" in threshold && threshold.target === "age_seconds") {
    const age = Math.floor((now - Date.parse(run.measurement.latest_record_at)) / 1_000);
    if (!Number.isFinite(age) || age < 0) return "Unknown · unavailable";
    const value = threshold.value_seconds;
    const breached = { less_than: age < value, less_than_or_equal: age <= value, greater_than: age > value, greater_than_or_equal: age >= value, equal: age === value, not_equal: age !== value }[threshold.comparison];
    return breached ? "Breached" : "Within configured threshold";
  }
  if (state === "within_configured_threshold") return "Within configured threshold";
  if (state === "breached") return "Breached";
  if (state === "not_configured") return "Not configured";
  if ((run.measurement?.type === "windowed_sum" && run.measurement.sum === null) || (run.measurement?.type === "latest_record_age" && run.measurement.latest_record_at === null)) return "Unknown · empty population";
  return "Unknown · unavailable";
}

function AddConnectionDialog({ onClose, onCreated }: { onClose: () => void; onCreated: (connection: ConnectionConfig) => void }) {
  const [form, setForm] = useState<ConnectionInput>({
    project_id: "data-platform", name: "", instance_id: "", environment: "production", engine: "postgresql", host: "", port: 5432,
    bootstrap_database: "postgres", username: "blackbear_monitor", tls_mode: "verify-full", password: "",
  });
  const [error, setError] = useState<string | null>(null);
  const [submitting, setSubmitting] = useState(false);
  const update = <K extends keyof ConnectionInput>(key: K, value: ConnectionInput[K]) => setForm((current) => ({ ...current, [key]: value }));
  const changeEngine = (engine: string) => setForm((current) => ({ ...current, engine, port: engine === "mssql" ? 1433 : 5432, bootstrap_database: engine === "mssql" ? "" : "postgres", tls_mode: "verify-full" }));
  const tlsModes = form.engine === "mssql" ? ["verify-full", "trust-server-certificate"] : form.engine === "postgresql" ? ["verify-full", "disable"] : ["verify-full"];

  async function submit(event: FormEvent) {
    event.preventDefault(); setSubmitting(true); setError(null);
    try {
      const connection = await requestJson<ConnectionConfig>("/api/v1/connections", { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(form) });
      onCreated(connection);
    } catch (reason) {
      setError(reason instanceof Error ? reason.message : "Unable to add connection");
    } finally { update("password", ""); setSubmitting(false); }
  }

  return <Modal title="Add connection" subtitle="Register a database target without storing a plaintext password." onClose={onClose}>
    <form className="connection-form" onSubmit={submit}>
      <div className="form-grid"><label>Connection name<input autoFocus required placeholder="Production warehouse" value={form.name} onChange={(event) => update("name", event.target.value)} /></label><label>Instance / cluster ID<input required placeholder="warehouse-primary" value={form.instance_id} onChange={(event) => update("instance_id", event.target.value)} /></label></div>
      <div className="form-grid"><label>Project<input required value={form.project_id} onChange={(event) => update("project_id", event.target.value)} /></label><label>Environment<input required value={form.environment} onChange={(event) => update("environment", event.target.value)} /></label></div>
      <div className="form-grid"><ScopeSelect allowAll={false} label="Engine" value={form.engine} options={["postgresql", "mssql"]} onChange={changeEngine} /><ScopeSelect allowAll={false} label="TLS mode" value={form.tls_mode} options={tlsModes} onChange={(value) => update("tls_mode", value)} /></div>
      <div className="form-grid endpoint"><label>Host<input required placeholder="db.internal" value={form.host} onChange={(event) => update("host", event.target.value)} /></label><label>Port<input min={1} max={65535} required type="number" value={form.port} onChange={(event) => update("port", Number(event.target.value))} /></label></div>
      <div className="form-grid"><label>Monitored database<input required placeholder={form.engine === "mssql" ? "application_database" : undefined} value={form.bootstrap_database} onChange={(event) => update("bootstrap_database", event.target.value)} /><small>Query evidence is collected only from this database resource.</small></label><label>Monitoring user<input required value={form.username} onChange={(event) => update("username", event.target.value)} /></label></div>
      <label>Database password<input autoComplete="new-password" maxLength={16384} required type="password" value={form.password} onChange={(event) => update("password", event.target.value)} /><small>Encrypted before it is written to the control store and never returned by the API.</small></label>
      {error ? <p className="form-error" role="alert">{error}</p> : null}
      <div className="modal-actions"><button onClick={onClose} type="button">Cancel</button><button className="primary-button" disabled={submitting} type="submit">{submitting ? "Adding…" : "Add connection"}</button></div>
    </form>
  </Modal>;
}

function ConnectionConfigDialog({ connection, onClose, onUpdated }: { connection: ConnectionConfig; onClose: () => void; onUpdated: (connection: ConnectionConfig) => void }) {
  const [current, setCurrent] = useState(connection);
  const [testResult, setTestResult] = useState<ConnectionTestResult | null>(null);
  const [working, setWorking] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [credentialPassword, setCredentialPassword] = useState("");
  const config = `project: ${current.project_id}\nname: ${current.name}\ninstance_id: ${current.instance_id}\nenvironment: ${current.environment}\nengine: ${current.engine}\nendpoint:\n  host: ${current.host}\n  port: ${current.port}\nbootstrap_database: ${current.bootstrap_database}\nusername: ${current.username}\ntls:\n  mode: ${current.tls_mode}\ncredential: ${current.credential_mode}`;

  async function testConnection() {
    setWorking(true); setError(null); setTestResult(null);
    try {
      const result = await requestJson<ConnectionTestResult>(`/api/v1/connections/${current.id}/test`, { method: "POST" });
      setCurrent(result.connection); setTestResult(result); onUpdated(result.connection);
    } catch (reason) {
      setError(reason instanceof Error ? reason.message : "Connection test failed");
    } finally { setWorking(false); }
  }

  async function setEnabled(enabled: boolean) {
    setWorking(true); setError(null);
    try {
      const updated = await requestJson<ConnectionConfig>(`/api/v1/connections/${current.id}/enabled`, { method: "PUT", headers: { "Content-Type": "application/json" }, body: JSON.stringify({ enabled }) });
      setCurrent(updated); onUpdated(updated);
    } catch (reason) {
      setError(reason instanceof Error ? reason.message : "Unable to update collection state");
    } finally { setWorking(false); }
  }
  async function rotateCredential() {
    setWorking(true); setError(null); setTestResult(null);
    try {
      const updated = await requestJson<ConnectionConfig>(`/api/v1/connections/${current.id}/credential`, { method: "PUT", headers: { "Content-Type": "application/json" }, body: JSON.stringify({ password: credentialPassword }) });
      setCurrent(updated); onUpdated(updated);
    } catch (reason) { setError(reason instanceof Error ? reason.message : "Unable to replace credential"); } finally { setCredentialPassword(""); setWorking(false); }
  }
  async function deleteCredential() {
    if (!window.confirm("Remove this stored credential and stop collection? The database login and permissions are not changed.")) return;
    setWorking(true); setError(null); setTestResult(null);
    try {
      const updated = await requestJson<ConnectionConfig>(`/api/v1/connections/${current.id}/credential`, { method: "DELETE" });
      setCurrent(updated); onUpdated(updated);
    } catch (reason) { setError(reason instanceof Error ? reason.message : "Unable to remove credential"); } finally { setCredentialPassword(""); setWorking(false); }
  }

  const scheduled = ["enabled", "connected", "degraded", "restricted", "unsupported"].includes(current.status);
  return <Modal title={current.name} subtitle="Test first, then explicitly enable scheduled collection." onClose={onClose}>
    <div className="config-safety"><StatusBadge status="healthy" label="Secret safe" /><span>The credential is encrypted at rest and its value is never returned by the API.</span></div>
    <pre className="config-code"><code>{config}</code></pre>
    <div className="credential-manager"><strong>Replace stored database credential</strong><span>Rotation stops scheduled collection and requires a fresh connection test before it can be enabled again.</span><label>New database password<input autoComplete="new-password" maxLength={16384} type="password" value={credentialPassword} onChange={(event) => setCredentialPassword(event.target.value)} /></label><div className="modal-actions"><button disabled={working} onClick={() => void deleteCredential()} type="button">Remove stored credential</button><button disabled={working || !credentialPassword} onClick={() => void rotateCredential()} type="button">Replace credential</button></div></div>
    {testResult ? <div className="notice" role="status"><strong>{testResult.eligible_for_enable ? "Connection qualified for collection" : "Connection reached, but collection is blocked"} · {testResult.report.engine_version}</strong><span>{humanize(testResult.report.support_state)} support · {testResult.report.duration_ms} ms · {testResult.report.capabilities.map((capability) => `${humanize(capability.capability)}: ${humanize(capability.state)}${capability.reason_code ? ` (${humanize(capability.reason_code)})` : ""}`).join(" · ")}</span>{testResult.blocking_reasons.length ? <span>Resolve before enabling: {testResult.blocking_reasons.map(humanize).join(", ")}</span> : null}</div> : null}
    {error ? <div className="connection-error" role="alert"><strong>Connection test failed</strong><span>{error}</span><small>Check that the database is running, the host and port are reachable from the Blackbear container, and the monitoring credential and TLS mode match the server.</small></div> : null}
    <div className="modal-actions"><button onClick={onClose} type="button">Done</button>{scheduled ? <button disabled={working} onClick={() => void setEnabled(false)} type="button">Disable collection</button> : <><button disabled={working} onClick={() => void testConnection()} type="button">{working ? "Testing…" : "Test connection"}</button><button className="primary-button" disabled={working || current.status !== "tested"} onClick={() => void setEnabled(true)} type="button">Enable collection</button></>}</div>
  </Modal>;
}

function UsersView({ currentUser }: { currentUser: User }) {
  const [users, setUsers] = useState<ManagedUser[]>([]);
  const [adding, setAdding] = useState(false);
  const [editing, setEditing] = useState<ManagedUser | null>(null);
  const [error, setError] = useState<string | null>(null);

  useEffect(() => {
    void requestJson<{ data: ManagedUser[] }>("/api/v1/users")
      .then((result) => setUsers(result.data))
      .catch((reason) => setError(reason instanceof Error ? reason.message : "Unable to load users"));
  }, []);

  return <div className="dashboard-stack">
    <section className="connections-toolbar"><div><strong>Local accounts</strong><span>Permissions are enforced by the API and project scope, not only by navigation.</span></div><button className="primary-button compact" onClick={() => setAdding(true)} type="button">＋ Add user</button></section>
    {error ? <div className="notice" role="alert"><strong>User management unavailable</strong><span>{error}</span></div> : null}
    <Panel title="Accounts and access" subtitle="Admin has global control; DBA and Viewer can be assigned to selected projects.">
      <div className="table-scroll"><table><thead><tr><th>User</th><th>Role</th><th>Project access</th><th>Status</th><th>Created</th><th /></tr></thead><tbody>
        {users.map((managed) => <tr key={managed.id}><td><strong>{managed.username}</strong><small>{managed.id === currentUser.id ? "Current account" : `User ID ${managed.id}`}</small></td><td><RoleBadge role={managed.role} /></td><td>{managed.role === "admin" ? "All projects" : managed.project_ids.length ? managed.project_ids.map(displayValue).join(", ") : "No projects"}</td><td><StatusBadge status={managed.disabled ? "critical" : "healthy"} label={managed.disabled ? "disabled" : "active"} /></td><td>{new Date(managed.created_at).toLocaleDateString()}</td><td><button className="table-action" onClick={() => setEditing(managed)} type="button">Manage</button></td></tr>)}
      </tbody></table></div>
    </Panel>
    {adding ? <UserDialog mode="create" onClose={() => setAdding(false)} onSaved={(saved) => { setUsers((current) => [...current, saved]); setAdding(false); }} /> : null}
    {editing ? <UserDialog mode="edit" user={editing} onClose={() => setEditing(null)} onSaved={(saved) => { setUsers((current) => current.map((item) => item.id === saved.id ? saved : item)); setEditing(null); }} /> : null}
  </div>;
}

function RoleBadge({ role }: { role: string }) {
  return <span className={`role-badge ${role}`}>{role.toUpperCase()}</span>;
}

function UserDialog({ mode, user, onClose, onSaved }: { mode: "create" | "edit"; user?: ManagedUser; onClose: () => void; onSaved: (user: ManagedUser) => void }) {
  const [username, setUsername] = useState(user?.username ?? "");
  const [password, setPassword] = useState("");
  const [role, setRole] = useState(user?.role ?? "viewer");
  const [projects, setProjects] = useState(user?.project_ids.join(", ") ?? "");
  const [disabled, setDisabled] = useState(user?.disabled ?? false);
  const [error, setError] = useState<string | null>(null);
  const [submitting, setSubmitting] = useState(false);

  async function submit(event: FormEvent) {
    event.preventDefault(); setSubmitting(true); setError(null);
    const project_ids = projects.split(",").map((project) => project.trim()).filter(Boolean);
    try {
      const saved = await requestJson<ManagedUser>(mode === "create" ? "/api/v1/users" : `/api/v1/users/${user!.id}`, {
        method: mode === "create" ? "POST" : "PUT",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(mode === "create" ? { username, password, role, project_ids } : { role, disabled, project_ids }),
      });
      onSaved(saved);
    } catch (reason) {
      setError(reason instanceof Error ? reason.message : "Unable to save user");
    } finally { setSubmitting(false); }
  }

  return <Modal title={mode === "create" ? "Add user" : `Manage ${user!.username}`} subtitle="Use project-scoped access for daily DBA and read-only work." onClose={onClose}>
    <form autoComplete="off" className="connection-form" onSubmit={submit}>
      {mode === "create" ? <div className="form-grid"><label>Username<input autoComplete="off" autoFocus minLength={3} maxLength={64} required value={username} onChange={(event) => setUsername(event.target.value)} /></label><label>Temporary password<input autoComplete="new-password" minLength={12} maxLength={128} required type="password" value={password} onChange={(event) => setPassword(event.target.value)} /></label></div> : null}
      <div className="form-grid"><ScopeSelect allowAll={false} label="Role" value={role} options={["admin", "dba", "viewer"]} onChange={setRole} /><label>Project IDs<input disabled={role === "admin"} placeholder="commerce-platform, data-platform" value={projects} onChange={(event) => setProjects(event.target.value)} /><small>{role === "admin" ? "Admins have access to every project." : "Comma-separated; an empty list grants no project data."}</small></label></div>
      {mode === "edit" ? <label className="check-field"><input checked={disabled} onChange={(event) => setDisabled(event.target.checked)} type="checkbox" /><span>Disable this account and revoke active sessions</span></label> : null}
      {error ? <p className="form-error" role="alert">{error}</p> : null}
      <div className="modal-actions"><button onClick={onClose} type="button">Cancel</button><button className="primary-button" disabled={submitting} type="submit">{submitting ? "Saving…" : "Save user"}</button></div>
    </form>
  </Modal>;
}

function StorageView() {
  const [storage, setStorage] = useState<StorageSettings | null>(null);
  const [error, setError] = useState<string | null>(null);
  useEffect(() => {
    void requestJson<StorageSettings>("/api/v1/settings/storage")
      .then(setStorage)
      .catch((reason) => setError(reason instanceof Error ? reason.message : "Unable to load storage configuration"));
  }, []);
  if (error) return <div className="notice" role="alert"><strong>Storage configuration unavailable</strong><span>{error}</span></div>;
  if (!storage) return <DashboardSkeleton />;
  const items = [
    ["Control database", storage.control_database, "Users, sessions, permissions, and connection metadata"],
    ["Durable outbox", storage.outbox_directory, `${formatBytes(storage.outbox_max_bytes)} maximum buffered evidence`],
    ["Export workspace", storage.export_directory, "Manual reports and local export artifacts"],
    ["Telemetry store", storage.telemetry_url, `${storage.telemetry_database} · ClickHouse HTTP endpoint`],
  ];
  return <div className="dashboard-stack">
    <div className="incident-banner"><NavIcon name="storage" /><div><strong>Persistent storage contract is configured</strong><span>Configuration is not a runtime health signal. Use readiness and collector evidence to verify operation.</span></div></div>
    <div className="storage-grid">{items.map(([label, value, detail]) => <article key={label}><span>{label}</span><code>{value}</code><p>{detail}</p><StatusBadge status="configured" label="configured" /></article>)}</div>
    <Panel title="Retention policy" subtitle="Configured through blackbear.toml or environment overrides."><div className="retention-grid"><div><strong>{storage.detail_retention_days} days</strong><span>Detailed evidence</span></div><div><strong>{storage.rollups_active ? `${storage.rollup_retention_days} days` : "Not active"}</strong><span>Rollup evidence (planned)</span></div><div><strong>{formatBytes(storage.outbox_max_bytes)}</strong><span>Offline outbox cap</span></div></div></Panel>
    <div className="config-safety"><StatusBadge status="healthy" label="Sanitized" /><span>This page exposes paths and retention only. Database passwords and encrypted credential material are never returned by the API.</span></div>
  </div>;
}

function Modal({ title, subtitle, onClose, children }: { title: string; subtitle: string; onClose: () => void; children: ReactNode }) {
  const titleId = useId();
  const dialogRef = useRef<HTMLElement>(null);
  const returnFocusRef = useRef<HTMLElement | null>(document.activeElement instanceof HTMLElement ? document.activeElement : null);
  const onCloseRef = useRef(onClose);
  onCloseRef.current = onClose;
  useEffect(() => {
    const dialog = dialogRef.current;
    (dialog?.querySelector<HTMLElement>(".connection-form input, .connection-form select, .connection-form textarea") ?? dialog?.querySelector<HTMLElement>("button, input, select, textarea, [href], [tabindex]:not([tabindex='-1'])"))?.focus();
    function handleKeyDown(event: KeyboardEvent) {
      if (event.key === "Escape") { event.preventDefault(); onCloseRef.current(); return; }
      if (event.key !== "Tab" || !dialog) return;
      const items = [...dialog.querySelectorAll<HTMLElement>("button:not(:disabled), input:not(:disabled), select:not(:disabled), textarea:not(:disabled), [href], [tabindex]:not([tabindex='-1'])")];
      if (!items.length) return;
      const first = items[0]; const last = items.at(-1)!;
      if (event.shiftKey && document.activeElement === first) { event.preventDefault(); last.focus(); }
      else if (!event.shiftKey && document.activeElement === last) { event.preventDefault(); first.focus(); }
    }
    document.addEventListener("keydown", handleKeyDown);
    return () => { document.removeEventListener("keydown", handleKeyDown); returnFocusRef.current?.focus(); };
  }, []);
  return <div className="modal-backdrop" role="presentation"><section aria-labelledby={titleId} aria-modal="true" className="modal-card" ref={dialogRef} role="dialog"><header><div><h2 id={titleId}>{title}</h2><p>{subtitle}</p></div><button aria-label="Close dialog" onClick={onClose} type="button">×</button></header><div className="modal-content">{children}</div></section></div>;
}

function SystemHealthView({ collectorHealth }: { collectorHealth: CollectorTargetHealth[] }) {
  if (collectorHealth.length === 0) {
    return <div className="notice" role="status"><strong>Collector evidence unavailable</strong><span>No collection attempt has completed for the selected scope. Blackbear cannot claim that its collectors are healthy yet.</span></div>;
  }
  return <div className="health-checks">{collectorHealth.map((health) => <article key={scopeKey(health.scope)}><StatusBadge status={health.status} /><div><strong>{health.scope.instance_id} · {health.scope.database_name}</strong><span>{health.connector} · last attempt {health.observed_at ? relativeTime(health.observed_at) : "not observed"} · {health.last_duration_ms ?? "unknown"} ms · next interval {health.effective_interval_seconds ?? "unknown"}s</span></div><small>{health.reason_code ?? `${health.last_observation_count ?? "unknown"} observations`}</small></article>)}</div>;
}

function MetricCard({ label, value, detail, trend, tone = "neutral" }: { label: string; value: string; detail: string; trend?: string; tone?: "neutral" | "good" | "warning" | "danger" }) {
  return <article className={`metric-card ${tone}`}><div><span>{label}</span>{trend ? <b>{trend}</b> : null}</div><strong>{value}</strong><p>{detail}</p></article>;
}

function Panel({ title, subtitle, action, className = "", children }: { title: string; subtitle: string; action?: ReactNode; className?: string; children: ReactNode }) {
  return <section className={`panel ${className}`}><header><div><h2>{title}</h2><p>{subtitle}</p></div>{action}</header><div className="panel-body">{children}</div></section>;
}

function LineChart({ points, labels }: { points: number[]; labels: string[] }) {
  const max = Math.max(...points, 1);
  const coordinates = points.map((value, index) => `${(index / Math.max(points.length - 1, 1)) * 600},${170 - (value / max) * 140}`).join(" ");
  const area = `0,180 ${coordinates} 600,180`;
  return (
    <div className="line-chart">
      <svg viewBox="0 0 600 180" preserveAspectRatio="none" role="img" aria-label="Database time trend">
        <defs><linearGradient id="chart-fill" x1="0" y1="0" x2="0" y2="1"><stop offset="0" stopColor="#d7a857" stopOpacity=".3" /><stop offset="1" stopColor="#d7a857" stopOpacity="0" /></linearGradient></defs>
        <g className="chart-grid"><line x1="0" y1="40" x2="600" y2="40" /><line x1="0" y1="100" x2="600" y2="100" /><line x1="0" y1="160" x2="600" y2="160" /></g>
        <polygon points={area} fill="url(#chart-fill)" /><polyline points={coordinates} fill="none" stroke="#d7a857" strokeWidth="3" vectorEffect="non-scaling-stroke" />
      </svg>
      <div className="chart-axis"><span>{labels[0] ? timeLabel(labels[0]) : "—"}</span><span>{labels.at(-1) ? timeLabel(labels.at(-1)!) : "—"}</span></div>
    </div>
  );
}

function WaitBars({ waits, large = false }: { waits: MonitoringOverview["waits"]; large?: boolean }) {
  const max = Math.max(...waits.map((wait) => wait.total_time_ms), 1);
  const colors = ["amber", "red", "blue", "violet"];
  return <div className={`wait-bars${large ? " large" : ""}`}>{[...waits].sort((a, b) => b.total_time_ms - a.total_time_ms).map((wait, index) => <div className="wait-row" key={wait.class}><span>{wait.class}</span><div><i className={colors[index]} style={{ width: `${(wait.total_time_ms / max) * 100}%` }} /></div><strong>{formatDuration(wait.total_time_ms)}</strong></div>)}</div>;
}

function CompactQueries({ queries }: { queries: QueryObservation[] }) {
  return <div className="compact-queries">{queries.map((query, index) => <div key={query.observation_id}><span>{index + 1}</span><code>{queryTextLabel(query)}</code><strong>{formatDuration(query.total_duration_ms)}</strong></div>)}</div>;
}

function DatabaseTable({ databases, expanded = false }: { databases: MonitoringOverview["databases"]; expanded?: boolean }) {
  return (
    <div className="table-scroll"><table><thead><tr><th>Database</th><th>Status</th><th>CPU</th>{expanded ? <th>Memory</th> : null}<th>Sessions</th><th>Cache hit</th><th>Replication</th></tr></thead><tbody>{databases.map((database) => <tr key={scopeKey(database.scope)}><td><strong>{database.scope.database_name}</strong><small>{database.scope.environment} · {database.scope.instance_id} · {displayValue(database.scope.engine)}</small></td><td><StatusBadge status={database.status} /></td><td>{decimal.format(database.cpu_percent)}%</td>{expanded ? <td>{decimal.format(database.memory_percent)}%</td> : null}<td>{number.format(database.active_sessions)}{database.blocked_sessions ? <em>{database.blocked_sessions} blocked</em> : null}</td><td>{decimal.format(database.cache_hit_percent)}%</td><td>{decimal.format(database.replication_lag_seconds)}s</td></tr>)}</tbody></table></div>
  );
}

function QueryTable({ queries }: { queries: QueryObservation[] }) {
  return <div className="table-scroll"><table><thead><tr><th>Normalized query / identity</th><th>Total time</th><th>Calls</th><th>Mean</th><th>Rows returned/affected</th></tr></thead><tbody>{queries.map((query) => <tr key={query.observation_id}><td><code>{queryTextLabel(query)}</code><small>{query.normalized_sql ? "Normalized query text" : "Query text omitted by collection policy"} · {query.scope.environment} · {query.scope.instance_id} · {query.scope.database_name}</small></td><td>{formatDuration(query.total_duration_ms)}</td><td>{number.format(query.calls)}</td><td>{query.mean_duration_ms === null ? "Unavailable" : `${decimal.format(query.mean_duration_ms)} ms`}</td><td>{number.format(query.rows)}</td></tr>)}</tbody></table></div>;
}

function SessionTable({ sessions }: { sessions: DatabaseSession[] }) {
  return <div className="table-scroll"><table><thead><tr><th>Session / query</th><th>State</th><th>User</th><th>Wait event</th><th>Duration</th></tr></thead><tbody>{sessions.map((session) => <tr key={`${scopeKey(session.scope)}-${session.session_id}`}><td><code>{session.query_summary}</code><small>PID {session.session_id} · {session.scope.instance_id}/{session.scope.database_name}</small></td><td><StatusBadge status={session.state === "blocked" ? "critical" : "healthy"} label={session.state} /></td><td>{session.database_user}<small>{session.application}</small></td><td>{session.wait_event ?? "—"}</td><td>{formatDuration(session.duration_ms)}</td></tr>)}{sessions.length === 0 ? <tr><td className="empty-state" colSpan={5}>No matching sessions.</td></tr> : null}</tbody></table></div>;
}

function AttentionItem({ tone, title, detail }: { tone: "neutral" | "warning" | "danger"; title: string; detail: string }) {
  return <div className="attention-item"><i className={tone} /><div><strong>{title}</strong><span>{detail}</span></div><b>›</b></div>;
}

function Gauge({ label, value, good = false }: { label: string; value: number; good?: boolean }) {
  const tone = good ? "good" : value >= 85 ? "danger" : value >= 70 ? "warning" : "good";
  return <div className="gauge"><div><span>{label}</span><strong>{decimal.format(value)}%</strong></div><div><i className={tone} style={{ width: `${Math.min(value, 100)}%` }} /></div></div>;
}

function StatusBadge({ status, label }: { status: string; label?: string }) {
  return <span className={`status-badge ${status}`}><i />{label ?? humanize(status)}</span>;
}

function DashboardSkeleton() {
  return <div className="dashboard-stack skeleton"><section className="metric-grid"><i /><i /><i /><i /></section><i className="skeleton-panel" /></div>;
}

function ScopeSelect({ label, value, options, optionLabels = {}, onChange, allowAll = true }: { label: string; value: string; options: string[]; optionLabels?: Record<string, string>; onChange: (value: string) => void; allowAll?: boolean }) {
  const [open, setOpen] = useState(false);
  const container = useRef<HTMLDivElement>(null);
  const choices = allowAll ? ["", ...options] : options;

  useEffect(() => {
    if (!open) return;
    const closeOutside = (event: PointerEvent) => {
      if (!container.current?.contains(event.target as Node)) setOpen(false);
    };
    const closeOnEscape = (event: KeyboardEvent) => {
      if (event.key === "Escape") setOpen(false);
    };
    document.addEventListener("pointerdown", closeOutside);
    document.addEventListener("keydown", closeOnEscape);
    return () => {
      document.removeEventListener("pointerdown", closeOutside);
      document.removeEventListener("keydown", closeOnEscape);
    };
  }, [open]);

  return (
    <div className={`scope-select${open ? " open" : ""}`} ref={container}>
      <button aria-expanded={open} aria-haspopup="listbox" aria-label={label} className="scope-trigger" onClick={() => setOpen((current) => !current)} type="button">
        <span>{label}</span><strong>{value ? optionLabels[value] ?? displayValue(value) : "All"}</strong><i>⌄</i>
      </button>
      {open ? (
        <div aria-label={`${label} options`} className="scope-menu" role="listbox">
          {choices.map((choice) => (
            <button aria-selected={choice === value} className={choice === value ? "selected" : ""} key={choice || "all"} onClick={() => { onChange(choice); setOpen(false); }} role="option" type="button">
              <span>{choice ? optionLabels[choice] ?? displayValue(choice) : "All"}</span>{choice === value ? <b>✓</b> : null}
            </button>
          ))}
        </div>
      ) : null}
    </div>
  );
}

type IconName = "overview" | "database" | "query" | "pulse" | "clock" | "link" | "gauge" | "network" | "plug" | "users" | "storage" | "shield" | "more";
function NavIcon({ name }: { name: IconName }) {
  const paths: Record<IconName, ReactNode> = {
    overview: <><rect x="3" y="3" width="7" height="7" rx="1" /><rect x="14" y="3" width="7" height="7" rx="1" /><rect x="3" y="14" width="7" height="7" rx="1" /><rect x="14" y="14" width="7" height="7" rx="1" /></>,
    database: <><ellipse cx="12" cy="5" rx="8" ry="3" /><path d="M4 5v7c0 1.7 3.6 3 8 3s8-1.3 8-3V5" /><path d="M4 12v7c0 1.7 3.6 3 8 3s8-1.3 8-3v-7" /></>,
    query: <><circle cx="10.5" cy="10.5" r="6.5" /><path d="m16 16 5 5" /><path d="M8 9h5M8 12h3" /></>,
    pulse: <path d="M2 12h4l2.3-6 4.1 12 2.4-6H22" />,
    clock: <><circle cx="12" cy="12" r="9" /><path d="M12 7v5l3 2" /></>,
    link: <><path d="m9 15-2 2a4 4 0 0 1-6-6l3-3a4 4 0 0 1 6 0" transform="translate(3 0)" /><path d="m15 9 2-2a4 4 0 0 1 6 6l-3 3a4 4 0 0 1-6 0" transform="translate(-3 0)" /></>,
    gauge: <><path d="M4 18a9 9 0 1 1 16 0" /><path d="m12 14 4-5" /><circle cx="12" cy="14" r="1" /></>,
    network: <><path d="M4 7h16M4 17h16" /><circle cx="7" cy="7" r="2" /><circle cx="17" cy="17" r="2" /><path d="m14 4 3 3-3 3M10 14l-3 3 3 3" /></>,
    plug: <><path d="M8 3v5M16 3v5M6 8h12v2a6 6 0 0 1-12 0V8ZM12 16v5" /></>,
    users: <><circle cx="9" cy="8" r="3" /><path d="M3 20v-2a5 5 0 0 1 10 0v2M16 4a3 3 0 0 1 0 6M16 14a5 5 0 0 1 5 5v1" /></>,
    storage: <><ellipse cx="12" cy="5" rx="8" ry="3" /><path d="M4 5v6c0 1.7 3.6 3 8 3s8-1.3 8-3V5M4 11v6c0 1.7 3.6 3 8 3s8-1.3 8-3v-6" /></>,
    shield: <path d="M12 2 4 5v6c0 5 3.4 8.8 8 11 4.6-2.2 8-6 8-11V5l-8-3Zm-3 10 2 2 4-5" />,
    more: <><circle cx="5" cy="12" r="1" /><circle cx="12" cy="12" r="1" /><circle cx="19" cy="12" r="1" /></>,
  };
  return <svg className="nav-icon" viewBox="0 0 24 24" aria-hidden="true">{paths[name]}</svg>;
}

function scopeOptions(scopes: DatabaseScope[], connections: ConnectionConfig[], filters: Filters) {
  const byProject = scopes.filter((scope) => !filters.project || scope.project_id === filters.project);
  const connectionsByProject = connections.filter((connection) => !filters.project || connection.project_id === filters.project);
  const byEnvironment = byProject.filter((scope) => !filters.environment || scope.environment === filters.environment);
  const byEngine = byEnvironment.filter((scope) => !filters.engine || scope.engine === filters.engine);
  const matchingConnections = connectionsByProject.filter((connection) => (!filters.environment || connection.environment === filters.environment) && (!filters.engine || connection.engine === filters.engine));
  const canonicalInstanceIds = new Set(matchingConnections.map((connection) => connection.id));
  const byInstance = byEngine.filter((scope) => !filters.instance || scope.instance_id === filters.instance);
  const instanceLabels = Object.fromEntries([
    ...byEngine.map((scope) => [scope.instance_id, scope.instance_id] as const),
    ...matchingConnections.map((connection) => [connection.id, connection.instance_id || connection.name] as const),
  ]);
  return {
    projects: unique([...scopes.map((scope) => scope.project_id), ...connections.map((connection) => connection.project_id)]),
    environments: unique([...byProject.map((scope) => scope.environment), ...connectionsByProject.map((connection) => connection.environment)]),
    engines: unique([...byEnvironment.map((scope) => scope.engine), ...connectionsByProject.filter((connection) => !filters.environment || connection.environment === filters.environment).map((connection) => connection.engine)]),
    // Telemetry and authorization use the immutable connection ID as the scope
    // value. Keep the operator-entered instance identifier as the label only.
    instances: unique([...byEngine.map((scope) => scope.instance_id), ...canonicalInstanceIds]),
    instanceLabels,
    databases: unique(byInstance.map((scope) => scope.database_name)),
  };
}

function scopeParameters(filters: Filters) {
  const parameters = new URLSearchParams();
  for (const [key, value] of Object.entries(filters)) if (value) parameters.set(key, value);
  return parameters;
}
function filtersFromUrl(): Filters { const p = new URLSearchParams(window.location.search); return { project: p.get("project") ?? "", environment: p.get("environment") ?? "", engine: p.get("engine") ?? "", instance: p.get("instance") ?? "", database: p.get("database") ?? "" }; }
function writeFiltersToUrl(filters: Filters) { const query = scopeParameters(filters).toString(); window.history.replaceState(null, "", `${window.location.pathname}${query ? `?${query}` : ""}`); }
function viewFromPath(): ViewName { const path = window.location.pathname.slice(1); if (path === "databases") return "instances"; const value = path as ViewName; return navigation.flatMap((group) => group.items).some((item) => item.view === value) ? value : "overview"; }
function unique(values: string[]) { return [...new Set(values)].sort(); }
function scopeKey(scope: DatabaseScope) { return `${scope.project_id}:${scope.environment}:${scope.engine}:${scope.instance_id}:${scope.database_name}`; }
function connectionStatusTone(status: string): string { return status === "connected" ? "connected" : status === "degraded" || status === "unsupported" ? "critical" : "warning"; }
function queryHealthTone(queries: TopQueriesResponse | null): string { if (!queries) return "loading"; if (queries.meta.result_state === "available" || queries.meta.result_state === "no_interval_activity") return "evidence"; if (queries.meta.result_state === "partial_available" || queries.meta.result_state === "baseline_pending" || queries.meta.result_state === "scope_selection_required") return "warning"; return "critical"; }
function queryWindowLabel(queries: TopQueriesResponse | null) {
  if (!queries) return "Loading evidence window";
  const windows = queries.meta.scope_states.filter((scope) => scope.window_start && scope.window_end);
  if (!windows.length) return "Evidence window unavailable";
  const distinctWindows = unique(windows.map((scope) => `${scope.window_start}|${scope.window_end}`));
  if (distinctWindows.length > 1) return `${distinctWindows.length} scope-specific evidence windows`;
  const start = new Date(windows[0].window_start!).getTime();
  const end = new Date(windows[0].window_end!).getTime();
  const format = (value: number) => new Date(value).toLocaleString([], { month: "short", day: "numeric", hour: "2-digit", minute: "2-digit", second: "2-digit" });
  return `${format(start)} → ${format(end)}`;
}
function queryTextLabel(query: QueryObservation) { return query.normalized_sql || `Query text omitted · ${query.fingerprint.slice(0, 16)}`; }
function queryEmptyStateTitle(state: TopQueriesResponse["meta"]["result_state"]) {
  if (state === "scope_selection_required") return "Select one database before ranking queries";
  if (state === "baseline_pending") return "Waiting for the next completed source interval";
  if (state === "reset_detected" || state === "gap_rebaseline") return "Collection is rebuilding a safe baseline";
  if (state === "evidence_incomplete") return "Some required query evidence could not be verified";
  return "No verified query evidence is available";
}
function queryEmptyStateDetail(state: TopQueriesResponse["meta"]["result_state"]) {
  if (state === "scope_selection_required") return "Query totals from different databases or source intervals are not directly comparable, so Blackbear will not create a fleet-wide ranking.";
  if (state === "baseline_pending") return "The first sample establishes a baseline. Query changes appear after another source interval closes.";
  if (state === "reset_detected" || state === "gap_rebaseline") return "Blackbear detected a counter reset or collection gap and will not compare incompatible samples.";
  if (state === "evidence_incomplete") return "Review the connection test and collector status before relying on this ranking.";
  return "Add, test, and enable a database connection, then wait for its first completed source interval.";
}
function engineInitial(engine: string) { return engine === "postgresql" ? "PG" : engine === "mssql" ? "MS" : engine === "clickhouse" ? "CH" : engine.slice(0, 2).toUpperCase(); }
function displayValue(value: string) {
  if (value === "postgresql") return "PostgreSQL";
  if (value === "mssql") return "SQL Server";
  if (value === "clickhouse") return "ClickHouse";
  return humanize(value);
}
function humanize(value: string) { return value.replaceAll("_", " ").replaceAll("-", " ").replace(/^./, (character) => character.toUpperCase()); }
function formatDuration(milliseconds: number) { return milliseconds >= 60_000 ? `${decimal.format(milliseconds / 60_000)}m` : milliseconds >= 1_000 ? `${decimal.format(milliseconds / 1_000)}s` : `${decimal.format(milliseconds)}ms`; }
function formatBytes(bytes: number) {
  const units = ["B", "KB", "MB", "GB", "TB"];
  let value = Math.max(bytes, 0);
  let unit = 0;
  while (value >= 1_000 && unit < units.length - 1) { value /= 1_000; unit += 1; }
  return `${decimal.format(value)} ${units[unit]}`;
}
function formatByteRate(bytesPerSecond: number) { return `${formatBytes(bytesPerSecond)}/s`; }
function relativeTime(value: string) { const seconds = Math.max(0, Math.round((Date.now() - new Date(value).getTime()) / 1_000)); return seconds < 5 ? "just now" : seconds < 60 ? `${seconds}s ago` : `${Math.floor(seconds / 60)}m ago`; }
function timeLabel(value: string) { return new Date(value).toLocaleTimeString([], { hour: "2-digit", minute: "2-digit" }); }
function handleRequestError(reason: unknown, setError: (value: string) => void, onSignedOut: () => void) { if (reason instanceof ApiError && reason.status === 401) onSignedOut(); else setError(reason instanceof Error ? reason.message : "Unable to load evidence"); }

class ApiError extends Error { constructor(public status: number, message: string) { super(message); } }
async function requestJson<T>(url: string, init?: RequestInit): Promise<T> {
  const response = await fetch(url, { cache: "no-store", ...init });
  if (!response.ok) {
    const body = await response.json().catch(() => null) as { error?: { message?: string } } | null;
    throw new ApiError(response.status, body?.error?.message ?? `API returned ${response.status}`);
  }
  return response.json() as Promise<T>;
}
