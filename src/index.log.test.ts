import { expect, it, vi } from "vitest";

const mocks = vi.hoisted(() => ({
  logger: {
    info: vi.fn(),
    error: vi.fn(),
    warn: vi.fn(),
    debug: vi.fn(),
    fatal: vi.fn(),
  },
}));

vi.mock("./logger.js", () => ({ logger: mocks.logger }));
vi.mock("./config.js", () => ({
  config: {
    temporal: {
      address: "temporal.test:7233",
      taskQueue: "test-queue",
      later: "later-temporal",
    },
    database: { url: "postgresql://user:database-value@db.test/aegis" },
    grpc: { runtimeUrl: "runtime.test:50051", later: "later-grpc" },
    http: { port: 3000, host: "0.0.0.0", later: "later-http" },
    worker: { maxConcurrentActivityTaskExecutions: 7, later: "later-worker" },
    logging: { level: "info" },
    nodeEnv: "test",
    serviceAccount: {
      keycloakHost: "http://iam.test",
      realm: "test-realm",
      clientId: "test-client",
      clientSecret: "account-value",
    },
  },
}));
vi.mock("./database.js", () => ({
  database: { connect: vi.fn(), disconnect: vi.fn() },
}));
vi.mock("./server.js", () => ({ startServer: vi.fn() }));
vi.mock("./worker.js", () => ({ startWorker: vi.fn() }));
vi.mock("./observability/metrics.js", () => ({
  startMetricsServer: vi.fn(),
}));

it("logs where the worker connects at its start, by named fields", async () => {
  await import("./index.js");
  await vi.waitFor(() =>
    expect(mocks.logger.info).toHaveBeenCalledWith(
      "AEGIS Temporal Worker started successfully",
    ),
  );

  const logged = JSON.stringify(
    Object.values(mocks.logger).flatMap((method) => method.mock.calls),
  );
  expect(logged).toContain("temporal.test:7233");
  expect(logged).toContain("runtime.test:50051");
  expect(logged).not.toContain("database-value");
  expect(logged).not.toContain("account-value");
  // A field added to a group is logged once it is named, not before.
  expect(logged).not.toContain("later-");
});
