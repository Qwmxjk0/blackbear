import { expect, test, type Page } from "@playwright/test";

const epoch = "2026-09-01T00:00:00.000Z";
const scope = { project_id: "test", environment: "test", engine: "postgresql", instance_id: "scope-a", database_name: "fixture" };
function queries(freshMs = 5_000, instance = "scope-a", partial = false) {
  const scoped = { ...scope, instance_id: instance };
  return {
    data: [{ observation_id: instance, observed_at: epoch, normalized_sql: `select '${instance}'`, fingerprint: instance, calls: 4, total_duration_ms: 60, mean_duration_ms: 15, rows: 8, scope: scoped }],
    meta: { generated_at: epoch, fresh_until: new Date(Date.parse(epoch) + freshMs).toISOString(), data_origin: "database_connector", as_of: epoch, collection_as_of: epoch, data_as_of: epoch, count: 1,
      result_state: partial ? "partial_available" : "available", reason_code: null, overall_availability: "available", overall_coverage: partial ? "partial" : "complete", expected_scope_count: 1,
      scope_states: [{ scope: scoped, result_state: partial ? "partial_available" : "available", availability: "available", coverage: partial ? "partial" : "complete", reason_code: null,
        collection_as_of: epoch, data_as_of: epoch, suppressed_delta_count: partial ? 1 : 0, suppression_reasons: partial ? ["counter_decrease"] : [], window_start: "2026-08-31T23:59:00Z", window_end: epoch }] },
  };
}
async function shell(page: Page) {
  await page.clock.install({ time: new Date(epoch) });
  await page.route("**/api/v1/auth/status", (route) => route.fulfill({ json: { needs_setup: false } }));
  await page.route("**/api/v1/auth/me", (route) => route.fulfill({ json: { id: 1, username: "fixture-admin", role: "admin", project_ids: [] } }));
  await page.route("**/api/v1/inventory/scopes", (route) => route.fulfill({ json: { data: [scope, { ...scope, instance_id: "scope-b" }] } }));
  await page.route("**/api/v1/connections", (route) => route.fulfill({ json: { data: [] } }));
  await page.route("**/api/v1/monitoring/overview?*", (route) => route.fulfill({ json: { captured_at: epoch, fresh_until: null, status: "unknown", evidence: { as_of: null, availability: "unsupported", coverage: "skipped", reason_code: "monitoring_collectors_not_implemented", results_may_be_stale: true, evidence_source: "database_connector" }, summary: null, series: [], waits: [], databases: [], sessions: [] } }));
  await page.route("**/api/v1/collector/health?*", (route) => route.fulfill({ json: { generated_at: epoch, data: [] } }));
}

test("expires exact query evidence locally even while refresh hangs", async ({ page }) => {
  await shell(page);
  let requests = 0;
  await page.route("**/api/v1/queries/top?*", (route) => { requests++; return requests === 1 ? route.fulfill({ json: queries() }) : new Promise<void>(() => {}); });
  await page.goto("/queries");
  const row = page.locator("tbody tr").first();
  await expect(row).toContainText("scope-a");
  await expect(row).toContainText("60");
  await expect(row).toContainText("15");
  await expect(row).toContainText("4");
  await expect(row).toContainText("8");
  await page.clock.runFor(6_000);
  await expect(page.getByText("Returned fingerprints")).toHaveCount(0);
  await expect(page.getByRole("region", { name: "Query evidence detail" })).toContainText("Revalidation required");
  await page.clock.runFor(16_000);
  for (let i = 0; i < 5; i++) await page.evaluate(() => window.dispatchEvent(new Event("focus")));
  expect(requests).toBe(2);
});

test("repeated old replies and a slow browser clock cannot renew an expired lease", async ({ page }) => {
  await shell(page);
  await page.clock.setSystemTime(new Date("2025-01-01T00:00:00Z"));
  await page.route("**/api/v1/queries/top?*", (route) => route.fulfill({ json: queries() }));
  await page.goto("/queries");
  await expect(page.getByText("Returned fingerprints")).toBeVisible();
  await page.clock.runFor(16_000);
  await expect(page.getByText("Returned fingerprints")).toHaveCount(0);
});

test("a failed refresh invalidates numbers and a fresh reply recovers", async ({ page }) => {
  await shell(page);
  let fail = false;
  let freshMs = 60_000;
  await page.route("**/api/v1/queries/top?*", (route) => fail ? route.fulfill({ status: 503, json: { error: { message: "fixture unavailable" } } }) : route.fulfill({ json: queries(freshMs) }));
  await page.goto("/queries");
  await expect(page.getByText("Returned fingerprints")).toBeVisible();
  fail = true;
  await page.evaluate(() => window.dispatchEvent(new Event("focus")));
  await expect(page.getByRole("alert")).toContainText("fixture unavailable");
  await expect(page.getByText("Returned fingerprints")).toHaveCount(0);
  fail = false; freshMs = 120_000;
  await page.evaluate(() => window.dispatchEvent(new Event("online")));
  await expect(page.getByText("Returned fingerprints")).toBeVisible();
});

test("scope changes hide cached rows immediately and ignore late old responses", async ({ page }) => {
  await shell(page);
  let releaseOld: (() => void) | undefined;
  let request = 0;
  await page.route("**/api/v1/queries/top?*", async (route) => {
    request++;
    if (request === 2) await new Promise<void>((resolve) => { releaseOld = resolve; });
    const instance = new URL(route.request().url()).searchParams.get("instance") ?? "scope-a";
    await route.fulfill({ json: queries(60_000, instance) }).catch(() => {});
  });
  await page.goto("/queries");
  await expect(page.locator("tbody")).toContainText("scope-a");
  await page.evaluate(() => window.dispatchEvent(new Event("focus")));
  await expect.poll(() => !!releaseOld).toBe(true);
  await page.getByLabel("Instance", { exact: true }).click();
  await page.getByRole("option", { name: "scope-b", exact: true }).click();
  await expect(page.locator("tbody")).toContainText("scope-b");
  releaseOld!();
  await expect(page.locator("tbody")).not.toContainText("scope-a");
});

test("PostgreSQL partial evidence gives its actual suppression reason", async ({ page }) => {
  await shell(page);
  await page.route("**/api/v1/queries/top?*", (route) => route.fulfill({ json: queries(60_000, "scope-a", true) }));
  await page.goto("/queries");
  await expect(page.getByRole("status")).toContainText("Counter decrease");
  await expect(page.getByRole("status")).not.toContainText("catch-up watermark");
});

test("management remains usable and does not lose a form during telemetry refresh", async ({ page }) => {
  await shell(page);
  await page.route("**/api/v1/queries/top?*", (route) => route.fulfill({ status: 503 }));
  await page.goto("/connections");
  await page.getByRole("button", { name: /Add connection/ }).first().click();
  const dialog = page.getByRole("dialog");
  await expect(dialog).toBeVisible();
  await dialog.getByLabel("Project", { exact: true }).fill("keep-this-project");
  await page.clock.runFor(31_000);
  await expect(dialog).toBeVisible();
  await expect(dialog.getByLabel("Project", { exact: true })).toHaveValue("keep-this-project");
});

async function monitorHistory(page: Page, age = false, rejected = false) {
  await shell(page);
  await page.route("**/api/v1/queries/top?*", (route) => route.fulfill({ json: queries() }));
  const monitor = { id: "monitor-one", project_id: "test", connection_id: "scope-a", name: "Fixture monitor", schema_name: "public", table_name: "events", time_column: "created_at",
    definition: { type: age ? "latest_record_age" : "windowed_count" }, interval_seconds: 300,
    threshold: age ? { target: "age_seconds", comparison: "greater_than", value_seconds: 10 } : { comparison: "greater_than", value: 10 },
    status: "enabled", revision: 1, schedule_generation: 1, tested_generation: 1, source_epoch: "fixture", last_checked_at: epoch, next_run_at: epoch };
  await page.route("**/api/v1/custom-monitors", (route) => route.fulfill({ json: { data: [monitor] } }));
  await page.route("**/api/v1/custom-monitors/targets", (route) => route.fulfill({ json: { data: [] } }));
  await page.route("**/api/v1/custom-monitors/monitor-one/runs?*", (route) => route.fulfill({ json: { captured_at: epoch, data: [{ run_id: "run-one", run_kind: "scheduled", monitor_id: monitor.id, scheduled_at: epoch, completed_at: epoch,
    source_as_of: epoch, fresh_until: new Date(Date.parse(epoch) + (age ? 60_000 : 5_000)).toISOString(), window_start: "2026-08-31T23:55:00Z", window_end: epoch,
    measurement: age ? { type: "latest_record_age", latest_record_at: "2026-08-31T23:59:51Z", age_seconds_at_source: 9 } : { type: "windowed_count", count: 7 },
    availability: "available", coverage: "complete", reason_code: null, threshold_state: "within_configured_threshold", threshold_state_at_collection: "within_configured_threshold", current_threshold_state: rejected ? "unknown" : "within_configured_threshold", database_operation_duration_ms: 2, missed_intervals: 0 }] } }));
  await page.goto("/monitors");
  await page.getByRole("button", { name: "View evidence", exact: true }).click();
  await expect(page.getByRole("dialog")).toContainText(rejected ? "Current: Unknown" : "Current: Within configured threshold");
}

test("monitor expiry preserves historical count but makes current threshold unknown", async ({ page }) => {
  await monitorHistory(page);
  await page.clock.runFor(6_000);
  const row = page.getByRole("dialog").locator("tbody tr");
  await expect(row).toContainText("Current: Unknown · stale");
  await expect(row).toContainText("Within configured threshold");
  await expect(row.locator("td").nth(1)).toContainText("7");
});

test("latest record age crosses its threshold between network refreshes", async ({ page }) => {
  await monitorHistory(page, true);
  await page.clock.runFor(3_000);
  await expect(page.getByRole("dialog")).toContainText("Current: Breached");
  await expect(page.getByRole("dialog").locator("tbody")).toContainText("Within configured threshold");
});

test("a server-rejected age result remains unknown as time advances", async ({ page }) => {
  await monitorHistory(page, true, true);
  await page.clock.runFor(3_000);
  await expect(page.getByRole("dialog")).toContainText("Current: Unknown");
  await expect(page.getByRole("dialog")).not.toContainText("Current: Breached");
  await expect(page.getByRole("dialog")).not.toContainText("Current: Within configured threshold");
});
