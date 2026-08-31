import { expect, test } from "@playwright/test";

test("renders real PostgreSQL complete evidence in Query Analytics", async ({ page }) => {
  test.skip(process.env.BLACKBEAR_E2E_ENGINE !== "postgresql", "PostgreSQL data-path acceptance only");
  const username = process.env.BLACKBEAR_E2E_ADMIN_USERNAME;
  const password = process.env.BLACKBEAR_E2E_ADMIN_PASSWORD;
  if (!username || !password) throw new Error("PostgreSQL E2E credentials are required");

  await page.goto("/");
  await page.getByLabel("Username").fill(username);
  await page.getByLabel("Password").fill(password);
  await page.getByRole("button", { name: "Sign in" }).click();
  await page.getByRole("button", { name: "Query analytics" }).click();

  await expect(page.getByRole("heading", { name: "Top query series" })).toBeVisible();
  await expect(page.getByText("Returned fingerprints")).toBeVisible();
  await expect(page.getByText("Partial query evidence")).toHaveCount(0);
  await expect(page.getByText("Top queries are not ready yet")).toHaveCount(0);
  await expect(page.locator("tbody tr").first()).toBeVisible();
  await expect(page.getByRole("region", { name: "Query evidence detail" })).toContainText("Available / Complete");
});
