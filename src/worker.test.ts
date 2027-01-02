import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

const { createWorker, temporal } = vi.hoisted(() => ({
  createWorker: vi.fn(),
  temporal: {
    address: "aegis-temporal:7233",
    namespace: "default",
    taskQueue: "aegis-agents",
    nodeId: undefined as string | undefined,
    imageBuildsTenant: undefined as string | undefined,
    tls: undefined as { caCertPath: string; serverName?: string } | undefined,
  },
}));

const { platformIdentity } = vi.hoisted(() => ({
  platformIdentity: {
    current: vi.fn<() => { certificatePem: string; keyPem: string }>(),
    onChange: vi.fn(),
  },
}));

vi.mock("node:fs/promises", () => ({
  readFile: vi.fn(async () => Buffer.from("ca")),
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
  platformIdentity: () => platformIdentity,
}));

vi.mock("./activities/index.js", () => ({
  runImageBuildActivity: vi.fn(),
  chooseBuildHostActivity: vi.fn(),
}));

vi.mock("./observability/metrics.js", () => ({
  instrumentActivity: (_name: string, fn: unknown) => fn,
}));

const { host } = vi.hoisted(() => ({
  host: {
    hostLoss: vi.fn<() => Promise<string | undefined>>(),
    untilHostLost: vi.fn<() => Promise<string | undefined>>(),
    untilHostRuns: vi.fn<() => Promise<void>>(),
    isDrained: vi.fn<() => Promise<boolean>>(),
    untilDrained: vi.fn<() => Promise<boolean>>(),
    untilDrainEnds: vi.fn<(signal: AbortSignal) => Promise<boolean>>(),
  },
}));
const { stop } = vi.hoisted(() => ({
  stop: { endWorkInHand: vi.fn(), workMayGoOn: vi.fn() },
}));
vi.mock("./stop.js", () => stop);
vi.mock("./host.js", () => host);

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
import { ENDS_WITHIN_MS, startWorker } from "./worker.js";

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
    platformIdentity.onChange.mockClear();
    platformIdentity.current
      .mockReset()
      .mockReturnValue({ certificatePem: "certificate", keyPem: "key" });
    host.hostLoss.mockReset().mockResolvedValue(undefined);
    host.untilHostLost.mockReset().mockReturnValue(new Promise(() => {}));
    host.untilHostRuns.mockReset().mockResolvedValue(undefined);
    host.isDrained.mockReset().mockResolvedValue(false);
    host.untilDrained.mockReset().mockReturnValue(new Promise(() => {}));
    host.untilDrainEnds.mockReset().mockReturnValue(new Promise(() => {}));
    stop.endWorkInHand.mockReset();
  });

  afterEach(() => {
    temporal.nodeId = undefined;
    temporal.imageBuildsTenant = undefined;
    temporal.tls = undefined;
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

  it("shows Temporal its platform certificate when the setting is there, and follows its renewals", async () => {
    temporal.tls = { caCertPath: "/tls/ca.crt" };

    await startWorker();

    expect(NativeConnection.connect).toHaveBeenLastCalledWith({
      address: "aegis-temporal:7233",
      tls: {
        serverRootCACertificate: Buffer.from("ca"),
        clientCertPair: {
          crt: Buffer.from("certificate"),
          key: Buffer.from("key"),
        },
      },
    });
    expect(platformIdentity.onChange).toHaveBeenCalledTimes(1);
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

  // aegis-architecture ITEM-362: a server without its container engine took
  // steps from Temporal and failed each of them.
  describe("on a server that cannot run a container", () => {
    /** A worker that runs until it is shut down and its work has ended. */
    function lastingWorker() {
      let end = () => {};
      const ended = new Promise<void>((resolve) => {
        end = resolve;
      });
      return {
        run: vi.fn(() => ended),
        shutdown: vi.fn(),
        getState: vi.fn(() => "RUNNING"),
        end: () => end(),
      };
    }

    /** A promise the test settles. */
    function told<T>() {
      let tell: (value: T) => void = () => {};
      const promise = new Promise<T>((resolve) => {
        tell = resolve;
      });
      return { promise, tell };
    }

    const settled = () => vi.advanceTimersByTimeAsync(0);

    beforeEach(() => {
      vi.useFakeTimers();
    });

    afterEach(() => {
      vi.useRealTimers();
    });

    it("stops taking work, says why, and takes it again once the server can", async () => {
      const [first, second] = [lastingWorker(), lastingWorker()];
      createWorker.mockResolvedValueOnce(first).mockResolvedValueOnce(second);
      const lost = told<string>();
      const runs = told<void>();
      host.untilHostLost.mockReturnValueOnce(lost.promise);
      host.untilHostRuns.mockReturnValueOnce(runs.promise);

      const working = startWorker();
      await settled();
      expect(startupView()).toEqual({ ready: true });

      lost.tell("podman_unreachable");
      await settled();
      expect(first.shutdown).toHaveBeenCalledTimes(1);
      expect(stop.endWorkInHand).toHaveBeenCalledWith("podman_unreachable");
      expect(startupView()).toEqual({
        ready: false,
        waiting_for: "this server to run containers again: podman_unreachable",
      });
      first.end();
      await settled();
      expect(createWorker).toHaveBeenCalledTimes(1);

      runs.tell();
      await settled();
      expect(createWorker).toHaveBeenCalledTimes(2);
      expect(second.run).toHaveBeenCalledTimes(1);
      expect(startupView()).toEqual({ ready: true });

      second.end();
      await working;
    });

    it("makes its next workers on a connection that shows the certificate it has by then", async () => {
      temporal.tls = { caCertPath: "/tls/ca.crt" };
      const [first, second] = [lastingWorker(), lastingWorker()];
      createWorker.mockResolvedValueOnce(first).mockResolvedValueOnce(second);
      const lost = told<string>();
      const runs = told<void>();
      host.untilHostLost.mockReturnValueOnce(lost.promise);
      host.untilHostRuns.mockReturnValueOnce(runs.promise);

      const working = startWorker();
      await settled();
      lost.tell("podman_unreachable");
      await settled();
      first.end();
      await settled();

      platformIdentity.current.mockReturnValue({
        certificatePem: "next",
        keyPem: "next key",
      });
      runs.tell();
      await settled();
      const [before, after] = started();
      expect(after.connection).not.toBe(before.connection);
      expect(NativeConnection.connect).toHaveBeenLastCalledWith(
        expect.objectContaining({
          tls: expect.objectContaining({
            clientCertPair: {
              crt: Buffer.from("next"),
              key: Buffer.from("next key"),
            },
          }),
        }),
      );
      expect(platformIdentity.onChange).toHaveBeenCalledTimes(1);

      second.end();
      await working;
    });

    it("takes no work at its start either", async () => {
      host.hostLoss.mockResolvedValue("fuse_daemon_unreachable");
      const runs = told<void>();
      host.untilHostRuns.mockReturnValueOnce(runs.promise);

      const working = startWorker();
      await settled();
      expect(createWorker).not.toHaveBeenCalled();
      expect(startupView().ready).toBe(false);

      runs.tell();
      await working;
      expect(createWorker).toHaveBeenCalledTimes(1);
    });

    // AEGIS ADR-152, Update `node-drain-2027-01-01`, O5 and O6.
    describe("and beside a node an operator drains", () => {
      const NODE = "11111111-2222-4333-8444-555555555555";

      beforeEach(() => {
        temporal.nodeId = NODE;
        temporal.imageBuildsTenant = "t-1";
      });

      it("leaves the shared queues alone, ends no work in hand, and goes on with its node's own", async () => {
        const [shared, own, builds] = [
          lastingWorker(),
          lastingWorker(),
          lastingWorker(),
        ];
        const again = [lastingWorker(), lastingWorker()];
        for (const worker of [shared, own, builds, ...again]) {
          createWorker.mockResolvedValueOnce(worker);
        }
        const drained = told<boolean>();
        const ended = told<boolean>();
        host.untilDrained.mockReturnValueOnce(drained.promise);
        host.untilDrainEnds.mockReturnValueOnce(ended.promise);

        const working = startWorker();
        await settled();
        // Work in hand may take as long as it takes.
        for (const options of [started()[0], started()[2]]) {
          expect(options.shutdownGraceTime).toBe("3650 days");
        }
        expect(started()[1]).not.toHaveProperty("shutdownGraceTime");

        drained.tell(true);
        await settled();
        expect(shared.shutdown).toHaveBeenCalledTimes(1);
        expect(builds.shutdown).toHaveBeenCalledTimes(1);
        expect(own.shutdown).not.toHaveBeenCalled();
        expect(stop.endWorkInHand).not.toHaveBeenCalled();

        // A second worker on a queue the first has not left is not made.
        ended.tell(true);
        await settled();
        expect(createWorker).toHaveBeenCalledTimes(3);
        shared.end();
        builds.end();
        await settled();
        expect(
          started()
            .slice(3)
            .map((options) => options.taskQueue),
        ).toEqual(["aegis-agents", "aegis-agents@image-builds@t-1"]);
        expect(again[0].run).toHaveBeenCalledTimes(1);

        for (const worker of [own, ...again]) worker.end();
        await working;
      });

      it("takes nothing from the shared queues at its start", async () => {
        const own = lastingWorker();
        createWorker.mockResolvedValueOnce(own);
        host.isDrained.mockResolvedValue(true);

        void startWorker();
        await settled();
        expect(started().map((options) => options.taskQueue)).toEqual([
          `aegis-agents@${NODE}`,
        ]);
        expect(own.run).toHaveBeenCalledTimes(1);
      });

      it("ends the work in hand when the server can run no container any more", async () => {
        const all = [lastingWorker(), lastingWorker(), lastingWorker()];
        for (const worker of all) createWorker.mockResolvedValueOnce(worker);
        const drained = told<boolean>();
        const lost = told<string>();
        host.untilDrained.mockReturnValueOnce(drained.promise);
        host.untilHostLost.mockReturnValueOnce(lost.promise);
        host.untilHostRuns.mockReturnValueOnce(new Promise(() => {}));

        void startWorker();
        await settled();
        drained.tell(true);
        await settled();
        lost.tell("podman_unreachable");
        await settled();
        expect(stop.endWorkInHand).toHaveBeenCalledWith("podman_unreachable");
        expect(all[1].shutdown).toHaveBeenCalledTimes(1);
      });

      // The last of these: the process stays told to stop.
      it("ends when the process is told to stop, and waits for no end of the drain", async () => {
        const own = lastingWorker();
        createWorker.mockResolvedValueOnce(own);
        host.isDrained.mockResolvedValue(true);
        host.untilDrainEnds.mockImplementationOnce(
          (signal) =>
            new Promise((resolve) => {
              signal.addEventListener("abort", () => resolve(false));
            }),
        );

        let over = false;
        void startWorker().then(() => {
          over = true;
        });
        await settled();
        process.emit("SIGTERM");
        expect(stop.endWorkInHand).toHaveBeenCalledTimes(1);
        await settled();
        expect(over, "its node's own work has not ended yet").toBe(false);
        own.end();
        await settled();
        expect(over).toBe(true);
      });
    });

    // Two workers on one queue at a time are not known to be allowed, and the
    // process that starts anew has none.
    it("ends, to be started again, when work from before does not end", async () => {
      createWorker.mockResolvedValueOnce(lastingWorker());
      host.untilHostLost.mockResolvedValueOnce("podman_unreachable");

      const outcome = expect(startWorker()).rejects.toThrow(
        "did not end within 60 s",
      );
      await vi.advanceTimersByTimeAsync(ENDS_WITHIN_MS);
      await outcome;
      expect(createWorker).toHaveBeenCalledTimes(1);
    });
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
