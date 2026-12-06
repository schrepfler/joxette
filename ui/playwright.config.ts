import { defineConfig, devices } from '@playwright/test'

// Smoke tests for the telemetry UI. The backend is mocked per test with page.route,
// so only the Vite dev server runs. Files are *.e2e.ts, which Vitest does not collect.
export default defineConfig({
  testDir: './e2e',
  testMatch: /.*\.e2e\.ts$/,
  timeout: 60_000,
  retries: 0,
  use: { baseURL: 'http://localhost:5179', viewport: { width: 1280, height: 900 } },
  projects: [{ name: 'chromium', use: { ...devices['Desktop Chrome'], viewport: { width: 1280, height: 900 } } }],
  webServer: {
    command: 'pnpm exec vite --port 5179 --strictPort',
    url: 'http://localhost:5179',
    reuseExistingServer: !process.env.CI,
    timeout: 120_000,
  },
})
