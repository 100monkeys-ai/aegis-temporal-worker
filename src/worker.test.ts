import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

const { createWorker, temporal } = vi.hoisted(() => ({
  createWorker: vi.fn(),
  temporal: {
    address: "aegis-temporal:7233",
    namespace: "default",
    taskQueue: "aegis-agents",
    nodeId: undefined as string | undefined,
    imageBuildsTenant: undefined as string | undefined,
  },
}));

vi.mock("@temporalio/worker", () => ({
  NativeConnection: { connect: vi.fn(async () => ({})) },
  Worker: { create: createWorker },
}));

vi.mock("./config.js", () => ({
  config: {
    temporal,
    worker: {
      maxConcurrentActivityTaskExecutions: 100,
      maxConcurrentWorkflowTaskExecutions: 100,
    },
  },
}));

vi.mock("./platform/config.js", () => ({
  platformConfigFromEnv: vi.fn(() => ({
    url: "aegis-core:50058",
    certificates: { mode: "volume" },
  })),
}));

vi.mock("./platform/client.js", () => ({
  startPlatform: vi.fn(async () => {}),
}));

vi.mock("./activities/index.js", () => ({
  runImageBuildActivity: vi.fn(),
  chooseBuildHostActivity: vi.fn(),
}));

vi.mock("./observability/metrics.js", () => ({
  instrumentActivity: (_name: string, fn: unknown) => fn,
}));

vi.mock("./logger.js", () => ({
  logger: { info: vi.fn(), error: vi.fn(), warn: vi.fn(), debug: vi.fn() },
}));

import {
  advertiseNodeTaskQueue,
  advertisedNodeTaskQueue,
} from "./placement.js";
import { NativeConnection } from "@temporalio/worker";
import { startPlatform } from "./platform/client.js";
import { START_RETRY_MS, startupView } from "./startup.js";
import { startWorker } from "./worker.js";

/** The options of each worker started, in order. */
const started = () =>
  createWorker.mock.calls.map(
    ([options]) => options as Record<string, unknown>,
  );

// AEGIS ADR-174 D6: the run's later states that use an unpushed image run on
// its build host, so each member's worker also polls a queue of its node's own.
describe("startWorker", () => {
  beforeEach(() => {
    createWorker.mockReset();
    createWorker.mockImplementation(async () => ({
      run: vi.fn(async () => {}),
    }));
  });

  afterEach(() => {
    temporal.nodeId = undefined;
    temporal.imageBuildsTenant = undefined;
    advertiseNodeTaskQueue(undefined);
  });

  it("also polls its node's own queue, for activities only, and advertises it", async () => {
    temporal.nodeId = "11111111-2222-4333-8444-555555555555";

    await startWorker();

    expect(started().map((options) => options.taskQueue)).toEqual([
      "aegis-agents",
      "aegis-agents@11111111-2222-4333-8444-555555555555",
    ]);
    const [shared, node] = started();
    expect(node).not.toHaveProperty("workflowsPath");
    expect(node.activities).toBe(shared.activities);
    expect(advertisedNodeTaskQueue()).toBe(
      "aegis-agents@11111111-2222-4333-8444-555555555555",
    );
    for (const result of createWorker.mock.results) {
      expect((await result.value).run).toHaveBeenCalledTimes(1);
    }
  });

  // Zaru ITEM-1681: only a build host takes a run's image builds.
  it("beside a build host, also polls its tenant's image-build queue, to answer which host takes a run's builds", async () => {
    temporal.nodeId = "11111111-2222-4333-8444-555555555555";
    temporal.imageBuildsTenant = "t-1";

    await startWorker();

    expect(started().map((options) => options.taskQueue)).toEqual([
      "aegis-agents",
      "aegis-agents@11111111-2222-4333-8444-555555555555",
      "aegis-agents@image-builds@t-1",
    ]);
    const builds = started()[2];
    expect(builds).not.toHaveProperty("workflowsPath");
    expect(Object.keys(builds.activities as object)).toEqual([
      "chooseBuildHostActivity",
    ]);
    for (const result of createWorker.mock.results) {
      expect((await result.value).run).toHaveBeenCalledTimes(1);
    }
  });

  it("polls no image-build queue when the tenant is blank, as an unset variable renders", async () => {
    temporal.nodeId = "11111111-2222-4333-8444-555555555555";
    temporal.imageBuildsTenant = "";

    await startWorker();

    expect(started()).toHaveLength(2);
  });

  // zaru ITEM-1866: each used to end the process at its first failure.
  it("waits for its certificate, then for Temporal, and is ready only once it can take work", async () => {
    vi.useFakeTimers();
    try {
      vi.mocked(startPlatform).mockRejectedValueOnce(new Error("ENOENT"));
      vi.mocked(NativeConnection.connect).mockRejectedValueOnce(
        new Error("connection refused"),
      );

      const starting = startWorker();
      await vi.advanceTimersByTimeAsync(0);
      expect(startupView()).toEqual({
        ready: false,
        waiting_for: "its platform certificate",
      });
      expect(createWorker).not.toHaveBeenCalled();

      await vi.advanceTimersByTimeAsync(START_RETRY_MS);
      expect(startupView()).toEqual({
        ready: false,
        waiting_for: "Temporal at aegis-temporal:7233",
      });

      await vi.advanceTimersByTimeAsync(START_RETRY_MS);
      await starting;
      expect(createWorker).toHaveBeenCalled();
      expect(startupView()).toEqual({ ready: true });
    } finally {
      vi.useRealTimers();
    }
  });

  it("does not start as a build host whose node is not named", async () => {
    temporal.imageBuildsTenant = "t-1";

    await expect(startWorker()).rejects.toThrow(
      "AEGIS_IMAGE_BUILDS_TENANT is set without AEGIS_NODE_ID",
    );
    expect(createWorker).not.toHaveBeenCalled();
  });

  it("polls the run's queue alone, and advertises none, when its node is not named", async () => {
    await startWorker();

    expect(started().map((options) => options.taskQueue)).toEqual([
      "aegis-agents",
    ]);
    expect(advertisedNodeTaskQueue()).toBeUndefined();
  });
});
