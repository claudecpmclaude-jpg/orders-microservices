import { defineConfig } from "vitest/config";

export default defineConfig({
  test: {
    testTimeout: 20_000,
    hookTimeout: 20_000,
    // Integration tests share one Postgres and one Redis; each test file uses its own namespace.
    fileParallelism: false,
  },
});
