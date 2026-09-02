import { expect, test, type BrowserContext } from "@playwright/test";

let authenticatedCookies: Awaited<ReturnType<BrowserContext["cookies"]>> | undefined;

async function signIn(page: import("@playwright/test").Page) {
  // Exercise login once, then reuse the authenticated browser session for UI scenarios.
  // Brute-force limits are tested independently and must not be disabled for E2E.
  if (authenticatedCookies) {
    await page.context().addCookies(authenticatedCookies);
    await page.goto("/");
    return;
  }
  const username = process.env.BLACKBEAR_E2E_ADMIN_USERNAME;
  const password = process.env.BLACKBEAR_E2E_ADMIN_PASSWORD;
  if (!username || !password) {
    throw new Error("BLACKBEAR_E2E_ADMIN_USERNAME and BLACKBEAR_E2E_ADMIN_PASSWORD are required");
  }
  await page.goto("/");
  await page.getByLabel("Username").fill(username);
  await page.getByLabel("Password").fill(password);
  await page.getByRole("button", { name: "Sign in" }).click();
  await expect(page.getByRole("button", { name: "Overview", exact: true })).toBeVisible();
  authenticatedCookies = await page.context().cookies();
}

function scopeState(availability: string, coverage: string, reasonCode: string, instance = "scope-a") {
  return {
    scope: { project_id: "e2e", environment: "test", engine: "mssql", instance_id: instance, database_name: "blackbear_test" },
    as_of: "2026-08-29T12:01:00Z", collection_as_of: "2026-08-29T12:01:05Z", data_as_of: "2026-08-29T12:01:00Z",
    collection_id: `collection-${instance}`, availability, coverage, reason_code: reasonCode,
    result_state: "evidence_incomplete", suppressed_delta_count: 0, suppression_reasons: [], suppression_details: [],
    suppression_details_truncated: false, window_start: "2026-08-29T12:00:00Z", window_end: "2026-08-29T12:01:00Z",
  };
}

async function mockQueries(page: import("@playwright/test").Page, body: unknown) {
  await page.route("**/api/v1/queries/top?*", (route) => route.fulfill({ json: body }));
}

test("renders real MSSQL partial evidence in Query Analytics", async ({ page }) => {
  test.skip(process.env.BLACKBEAR_E2E_ENGINE === "postgresql", "MSSQL data-path acceptance only");
  await signIn(page);
  await page.getByRole("button", { name: "Query analytics" }).click();

  await expect(page.getByRole("status")).toContainText("Partial query evidence");
  await expect(page.getByRole("status")).toContainText("without a catch-up watermark");
  await expect(page.getByRole("heading", { name: "Top query series" })).toBeVisible();
  await expect(page.getByText("Returned fingerprints")).toBeVisible();
  await expect(page.getByText("Calls in displayed queries")).toBeVisible();
  await expect(page.getByText("Top queries unavailable")).toHaveCount(0);
  await expect(page.locator("tbody tr").first()).toBeVisible();
});

test("does not rank totals across multiple database scopes", async ({ page }) => {
  await mockQueries(page, { data: [], meta: { generated_at: "2026-08-29T12:01:05Z", fresh_until: "2026-08-29T12:04:05Z", data_origin: "database_connector", as_of: "2026-08-29T12:01:00Z", collection_as_of: "2026-08-29T12:01:05Z", data_as_of: "2026-08-29T12:01:00Z", result_state: "scope_selection_required", reason_code: "query_ranking_requires_single_scope", overall_availability: "unknown", overall_coverage: "partial", results_incomplete: true, results_may_be_stale: false, scope_count: 2, expected_scope_count: 2, missing_scope_count: 0, degraded_scope_count: 1, expired_scope_count: 0, scope_states: [scopeState("available", "complete", "", "scope-a"), scopeState("available", "partial", "query_store_recent_window_bounded", "scope-b")], count: 0, scope: {} } });
  await signIn(page);
  await page.getByRole("button", { name: "Query analytics" }).click();
  await expect(page.getByRole("heading", { name: "Select one database scope" })).toBeVisible();
  await expect(page.getByText("Use the Instance and Database filters above.")).toBeVisible();
  await expect(page.getByText("Returned fingerprints")).toHaveCount(0);
  await expect(page.getByRole("button", { name: /Review collection setup|Add a database connection/ })).toHaveCount(0);
});

for (const evidence of [
  { availability: "restricted", coverage: "skipped", reason: "query_store_permission_restricted", label: "Restricted / Skipped" },
  { availability: "stale", coverage: "partial", reason: "query_source_data_stale", label: "Stale / Partial" },
]) {
  test(`preserves ${evidence.availability} evidence without numeric rows`, async ({ page }) => {
    await mockQueries(page, { data: [], meta: { generated_at: "2026-08-29T12:20:00Z", data_origin: "database_connector", as_of: "2026-08-29T12:01:00Z", collection_as_of: "2026-08-29T12:01:05Z", data_as_of: "2026-08-29T12:01:00Z", result_state: "evidence_incomplete", reason_code: null, overall_availability: evidence.availability, overall_coverage: evidence.coverage, results_incomplete: true, results_may_be_stale: evidence.availability === "stale", scope_count: 1, expected_scope_count: 1, missing_scope_count: 0, degraded_scope_count: 1, expired_scope_count: evidence.availability === "stale" ? 1 : 0, scope_states: [scopeState(evidence.availability, evidence.coverage, evidence.reason)], count: 0, scope: {} } });
    await signIn(page);
    await page.getByRole("button", { name: "Query analytics" }).click();
    await expect(page.getByRole("region", { name: "Query evidence detail" })).toContainText(evidence.label);
    await expect(page.getByRole("region", { name: "Query evidence detail" })).toContainText(new RegExp(evidence.reason.replaceAll("_", " "), "i"));
    await expect(page.getByText("Returned fingerprints")).toHaveCount(0);
  });
}

test("labels row-limited partial evidence as displayed subtotals", async ({ page }) => {
  const state = scopeState("available", "partial", "query_store_row_or_batch_limit");
  state.result_state = "partial_available";
  await mockQueries(page, { data: [{ observation_id: "one", observed_at: "2026-08-29T12:01:00Z", normalized_sql: "", fingerprint: "abcdef0123456789", calls: 2, total_duration_ms: 50, mean_duration_ms: 25, rows: 4, scope: state.scope }], meta: { generated_at: "2026-08-29T12:01:05Z", fresh_until: "2026-08-29T12:04:05Z", data_origin: "database_connector", as_of: "2026-08-29T12:01:00Z", collection_as_of: "2026-08-29T12:01:05Z", data_as_of: "2026-08-29T12:01:00Z", result_state: "partial_available", reason_code: null, overall_availability: "available", overall_coverage: "partial", results_incomplete: true, results_may_be_stale: false, scope_count: 1, expected_scope_count: 1, missing_scope_count: 0, degraded_scope_count: 1, expired_scope_count: 0, scope_states: [state], count: 1, scope: {} } });
  await signIn(page);
  await page.getByRole("button", { name: "Query analytics" }).click();
  await expect(page.getByRole("status")).toContainText("source rows or collection batches reached a configured bound");
  await expect(page.getByRole("status")).toContainText("displayed values are subtotals only");
});

test("uses the canonical connection ID while displaying the operator instance label", async ({ page }) => {
  const requestedQueryUrls: string[] = [];
  const connection = { id: "conn-123", project_id: "e2e", name: "ERP primary", instance_id: "erp-primary", environment: "test", engine: "mssql", host: "127.0.0.1", port: 1433, bootstrap_database: "blackbear_test", username: "monitor", tls_mode: "verify-full", credential_mode: "encrypted_v1", credential_configured: true, status: "enabled", last_checked_at: "2026-08-29T12:00:00Z" };
  await page.route("**/api/v1/connections", (route) => route.fulfill({ json: { data: [connection] } }));
  await page.route("**/api/v1/inventory/scopes", (route) => route.fulfill({ json: { data: [{ project_id: "e2e", environment: "test", engine: "mssql", instance_id: "conn-123", database_name: "blackbear_test" }] } }));
  await page.route("**/api/v1/queries/top?*", (route) => {
    requestedQueryUrls.push(route.request().url());
    return route.fulfill({ json: { data: [], meta: { generated_at: "2026-08-29T12:01:05Z", fresh_until: "2026-08-29T12:04:05Z", data_origin: "database_connector", as_of: null, collection_as_of: null, data_as_of: null, result_state: "evidence_unavailable", reason_code: null, overall_availability: "unknown", overall_coverage: "skipped", results_incomplete: true, results_may_be_stale: false, scope_count: 0, expected_scope_count: 1, missing_scope_count: 1, degraded_scope_count: 1, expired_scope_count: 0, scope_states: [], count: 0, scope: {} } } });
  });

  await signIn(page);
  await page.getByLabel("Instance").click();
  await expect(page.getByRole("option", { name: "conn-123", exact: true })).toHaveCount(0);
  await page.getByRole("option", { name: "erp-primary", exact: true }).click();

  await expect(page.getByLabel("Instance")).toContainText("erp-primary");
  await expect.poll(() => requestedQueryUrls.some((url) => new URL(url).searchParams.get("instance") === "conn-123")).toBe(true);
});

test("keeps the mobile M2 navigation stable and labeled through More", async ({ page }) => {
  await page.setViewportSize({ width: 390, height: 844 });
  await signIn(page);

  for (const name of ["Overview", "Query analytics", "Connections", "System health", "More navigation"]) {
    await expect(page.getByRole("button", { name, exact: true })).toBeVisible();
  }
  await expect(page.getByRole("button", { name: "Live activity", exact: true })).toHaveCount(0);
  await page.getByRole("button", { name: "More navigation", exact: true }).click();
  await expect(page.getByRole("region", { name: "More navigation" })).toContainText("Custom monitors");
  await expect(page.getByRole("region", { name: "More navigation" })).toContainText("Users & permissions");
  await expect(page.getByRole("region", { name: "More navigation" })).toContainText("Storage");
  await expect.poll(() => page.evaluate(() => document.body.scrollWidth)).toBe(390);
});

test("labels connection dialogs and closes them with Escape", async ({ page }) => {
  await signIn(page);
  await page.getByRole("button", { name: "Connections", exact: true }).click();
  await page.getByRole("button", { name: /Show config|Continue setup/ }).first().click();
  const dialog = page.getByRole("dialog");
  await expect(dialog).toBeVisible();
  await expect(dialog).toHaveAccessibleName(/MSSQL|SQL Server/i);
  await page.keyboard.press("Escape");
  await expect(dialog).toHaveCount(0);
});
