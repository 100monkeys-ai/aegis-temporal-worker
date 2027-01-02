import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

vi.mock("./logger.js", () => ({
  logger: { info: vi.fn(), error: vi.fn(), warn: vi.fn(), debug: vi.fn() },
}));

import {
  ASK_EVERY_MS,
  hostLoss,
  isDrained,
  untilDrained,
  untilDrainEnds,
  untilHostLost,
  untilHostRuns,
} from "./host.js";

const core = vi.fn<typeof fetch>();

/** What core answers on /health/ready from now on. */
function coreSays(status: number, body: unknown): void {
  core.mockImplementation(
    async () => new Response(JSON.stringify(body), { status }),
  );
}

const fit = () => coreSays(200, { status: "ready" });
const lost = (unfit = "podman_unreachable") =>
  coreSays(503, { status: "unfit", unfit });

describe("the server this worker runs on", () => {
  beforeEach(() => {
    vi.useFakeTimers();
    vi.stubGlobal("fetch", core);
    vi.stubEnv("AEGIS_ORCHESTRATOR_URL", "http://core.test");
    fit();
  });

  afterEach(() => {
    vi.useRealTimers();
    vi.unstubAllGlobals();
    vi.unstubAllEnvs();
    core.mockReset();
  });

  it("is asked of its own core", async () => {
    await hostLoss();
    expect(core.mock.calls[0][0]).toBe("http://core.test/health/ready");
  });

  it.each([
    "podman_unreachable",
    "fuse_daemon_unreachable",
    "file_service_unreachable",
  ])("cannot run a container when core says %s", async (reason) => {
    lost(reason);
    expect(await hostLoss()).toBe(reason);
  });

  // Core may restart, or lose the database: that says nothing of the engine.
  it.each([
    ["is fit", fit],
    [
      "is cut off from the database",
      () => lost("database_unreachable_from_this_node"),
    ],
    [
      "does not answer",
      () => core.mockRejectedValue(new Error("connection refused")),
    ],
    [
      "answers something else",
      () => core.mockImplementation(async () => new Response("<html>")),
    ],
  ])("is not lost when core %s", async (_, say) => {
    say();
    expect(await hostLoss()).toBeUndefined();
  });

  it("is asked again and again until it is lost", async () => {
    const watch = new AbortController();
    const ended = untilHostLost(watch.signal);
    await vi.advanceTimersByTimeAsync(3 * ASK_EVERY_MS);
    expect(core).toHaveBeenCalledTimes(3);
    lost();
    await vi.advanceTimersByTimeAsync(ASK_EVERY_MS);
    expect(await ended).toBe("podman_unreachable");
  });

  it("is asked no more once nobody waits", async () => {
    const watch = new AbortController();
    const ended = untilHostLost(watch.signal);
    watch.abort();
    expect(await ended).toBeUndefined();
    await vi.advanceTimersByTimeAsync(3 * ASK_EVERY_MS);
    expect(core).not.toHaveBeenCalled();
  });

  // AEGIS ADR-152, Update `node-drain-2027-01-01`.
  it("is drained when core says so, and still runs containers", async () => {
    expect(await isDrained()).toBe(false);
    lost("draining");
    expect(await isDrained()).toBe(true);
    expect(await hostLoss()).toBeUndefined();
    const runs = untilHostRuns();
    await vi.advanceTimersByTimeAsync(ASK_EVERY_MS);
    await runs;
  });

  it("is not known to be drained or not while core is silent", async () => {
    core.mockRejectedValue(new Error("connection refused"));
    await expect(isDrained()).rejects.toThrow("did not say");
  });

  it("is drained from core's word on, and until core is ready again", async () => {
    const watch = new AbortController();
    const drained = untilDrained(watch.signal);
    core.mockRejectedValue(new Error("connection refused"));
    await vi.advanceTimersByTimeAsync(ASK_EVERY_MS);
    lost("draining");
    await vi.advanceTimersByTimeAsync(ASK_EVERY_MS);
    expect(await drained).toBe(true);

    let over = false;
    void untilDrainEnds(watch.signal).then((ended) => {
      over = ended;
    });
    core.mockRejectedValue(new Error("connection refused"));
    await vi.advanceTimersByTimeAsync(ASK_EVERY_MS);
    expect(over, "a core that restarts has not ended it").toBe(false);
    fit();
    await vi.advanceTimersByTimeAsync(ASK_EVERY_MS);
    expect(over).toBe(true);
  });

  it("runs containers again only once core says so", async () => {
    lost();
    let runs = false;
    void untilHostRuns().then(() => {
      runs = true;
    });
    await vi.advanceTimersByTimeAsync(ASK_EVERY_MS);
    expect(runs).toBe(false);
    core.mockRejectedValue(new Error("connection refused"));
    await vi.advanceTimersByTimeAsync(ASK_EVERY_MS);
    expect(runs, "a core that is silent has not said it").toBe(false);
    fit();
    await vi.advanceTimersByTimeAsync(ASK_EVERY_MS);
    expect(runs).toBe(true);
  });
});
