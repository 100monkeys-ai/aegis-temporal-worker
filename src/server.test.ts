import type { AddressInfo } from "node:net";
import { beforeEach, describe, expect, it, vi } from "vitest";

describe("GET /health", () => {
  beforeEach(() => {
    vi.resetModules();
    vi.stubEnv("DATABASE_URL", "postgresql://aegis:aegis@localhost:5432/aegis");
  });

  // zaru ITEM-1866: a worker that cannot take work must not read as healthy.
  it("answers 503 until the worker is ready, then 200", async () => {
    const { app } = await import("./server.js");
    const { markReady } = await import("./startup.js");
    const server = app.listen(0, "127.0.0.1");
    try {
      await new Promise((resolve) => server.once("listening", resolve));
      const { port } = server.address() as AddressInfo;
      const health = () => fetch(`http://127.0.0.1:${port}/health`);

      const starting = await health();
      expect(starting.status).toBe(503);
      expect(await starting.json()).toMatchObject({ status: "starting" });

      markReady();
      const ready = await health();
      expect(ready.status).toBe(200);
      expect(await ready.json()).toMatchObject({ status: "healthy" });
    } finally {
      server.close();
    }
  });
});

describe("isWorkflowDefinitionRegistrationPayload", () => {
  beforeEach(() => {
    vi.resetModules();
    vi.stubEnv("DATABASE_URL", "postgresql://aegis:aegis@localhost:5432/aegis");
  });

  it("accepts workflow definitions that include tenant and version", async () => {
    const { isWorkflowDefinitionRegistrationPayload } =
      await import("./server.js");

    expect(
      isWorkflowDefinitionRegistrationPayload({
        workflow_id: "wf-1",
        tenant_id: "local",
        name: "builtin-workflow-generator",
        version: "1.0.0",
        initial_state: "START",
        context: {},
        states: {
          START: {
            kind: "System",
            command: "echo ok",
            transitions: [],
          },
        },
      }),
    ).toBe(true);
  });

  it("rejects workflow definitions missing tenant_id", async () => {
    const { isWorkflowDefinitionRegistrationPayload } =
      await import("./server.js");

    expect(
      isWorkflowDefinitionRegistrationPayload({
        workflow_id: "wf-1",
        name: "builtin-workflow-generator",
        version: "1.0.0",
        initial_state: "START",
        context: {},
        states: {},
      }),
    ).toBe(false);
  });
});
