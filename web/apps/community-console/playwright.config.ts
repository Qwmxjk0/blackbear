import { defineConfig, devices } from "@playwright/test";

const baseURL = process.env.BLACKBEAR_E2E_BASE_URL;

if (!baseURL) {
  throw new Error("BLACKBEAR_E2E_BASE_URL is required");
}

export default defineConfig({
  testDir: "./tests",
  fullyParallel: false,
  forbidOnly: true,
  retries: 0,
  workers: 1,
  reporter: "line",
  use: {
    baseURL,
    screenshot: "only-on-failure",
    trace: "retain-on-failure",
  },
  projects: [
    {
      name: "chromium",
      use: { ...devices["Desktop Chrome"] },
    },
  ],
});
