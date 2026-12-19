import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

const { errorLog } = vi.hoisted(() => ({ errorLog: vi.fn() }));

const { getServiceToken } = vi.hoisted(() => ({
  getServiceToken: vi.fn(),
}));

vi.mock("../auth/token-manager.js", () => ({ getServiceToken }));

vi.mock("../logger.js", () => ({
  logger: { info: vi.fn(), warn: vi.fn(), error: errorLog, debug: vi.fn() },
}));

import {
  PUBLISH_EVENT_TIMEOUT_MS,
  publishEventActivity,
} from "./event-activities.js";

const EVENT = {
  event_type: "WorkflowStateEntered",
  execution_id: "f6e31891-0000-4000-8000-000000000000",
  temporal_sequence_number: 7,
};

/**
 * A POST to `/v1/temporal-events` that is never answered must not hold the
 * activity to its start-to-close (about ten minutes, run f6e31891 on
 * 2026-12-13): the publish gives up well before it, logs why, and throws so
 * Temporal retries.
 */
describe("publishEventActivity", () => {
  beforeEach(() => {
    vi.useFakeTimers();
    errorLog.mockReset();
    getServiceToken.mockReset();
    getServiceToken.mockResolvedValue("test-token");
  });

  afterEach(() => {
    vi.useRealTimers();
    vi.unstubAllGlobals();
  });

  it("gives up on an unanswered POST well before the activity's ten minutes, and logs it", async () => {
    let signal: AbortSignal | undefined;
    vi.stubGlobal(
      "fetch",
      vi.fn((_url: string, init: RequestInit) => {
        signal = init.signal ?? undefined;
        // Answers only when aborted, as a stuck connection does.
        return new Promise((_resolve, reject) => {
          init.signal?.addEventListener("abort", () =>
            reject(init.signal?.reason),
          );
        });
      }),
    );

    const published = publishEventActivity(EVENT);
    const outcome = published.then(
      () => "resolved",
      (error: unknown) => error,
    );
    await vi.advanceTimersByTimeAsync(PUBLISH_EVENT_TIMEOUT_MS);

    expect(PUBLISH_EVENT_TIMEOUT_MS).toBeLessThanOrEqual(60_000);
    expect(signal, "the POST carries no abort signal").toBeDefined();
    const error = await outcome;
    expect(error).toBeInstanceOf(Error);
    expect(String((error as Error).message)).toMatch(/did not answer within/);
    expect(errorLog).toHaveBeenCalledWith(
      expect.objectContaining({
        event_type: EVENT.event_type,
        execution_id: EVENT.execution_id,
        timeout_ms: PUBLISH_EVENT_TIMEOUT_MS,
      }),
      expect.stringContaining("Failed to publish event"),
    );
  });

  it("publishes an answered event and clears its timer", async () => {
    vi.stubGlobal(
      "fetch",
      vi.fn(async () => new Response("{}", { status: 200 })),
    );
    await expect(publishEventActivity(EVENT)).resolves.toBeUndefined();
    expect(vi.getTimerCount(), "the timeout outlived the publish").toBe(0);
    expect(errorLog).not.toHaveBeenCalled();
  });

  // Execution eea94d78 (2026-12-19): the run's first publish hung past its
  // 30 s timeout because the token was fetched outside it. The one deadline
  // covers the token and the POST together.
  it("gives up within its timeout when the token never comes", async () => {
    getServiceToken.mockReset();
    getServiceToken.mockImplementation(
      (signal?: AbortSignal) =>
        new Promise((_resolve, reject) => {
          signal?.addEventListener("abort", () => reject(signal.reason));
        }),
    );
    const fetchMock = vi.fn();
    vi.stubGlobal("fetch", fetchMock);

    const outcome = publishEventActivity(EVENT).then(
      () => "resolved",
      (error: unknown) => error,
    );
    await vi.advanceTimersByTimeAsync(PUBLISH_EVENT_TIMEOUT_MS);
    await vi.advanceTimersByTimeAsync(0);

    const settled = await Promise.race([
      outcome,
      Promise.resolve("still waiting"),
    ]);
    expect(settled, "the publish outlived its timeout").not.toBe(
      "still waiting",
    );
    expect(settled).toBeInstanceOf(Error);
    expect(String((settled as Error).message)).toMatch(/did not answer within/);
    expect(fetchMock).not.toHaveBeenCalled();
  });
});
