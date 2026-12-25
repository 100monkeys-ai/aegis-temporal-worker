import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

const logger = vi.hoisted(() => ({
  info: vi.fn(),
  warn: vi.fn(),
  error: vi.fn(),
  debug: vi.fn(),
}));
vi.mock("./logger.js", () => ({ logger }));

import {
  START_RETRY_MS,
  START_WAIT_LIMIT_MS,
  startupView,
  waitFor,
} from "./startup.js";

// zaru ITEM-1866: a worker whose certificate was not there yet exited, and was
// started again, without end; at any one look it read as running.
describe("waitFor", () => {
  beforeEach(() => {
    vi.useFakeTimers();
    vi.clearAllMocks();
  });

  afterEach(() => {
    vi.useRealTimers();
  });

  it("tries again until what it needs is ready, and says once what it waits for", async () => {
    const attempt = vi
      .fn<() => Promise<string>>()
      .mockRejectedValueOnce(new Error("ENOENT: cert.pem"))
      .mockRejectedValueOnce(new Error("ENOENT: cert.pem"))
      .mockResolvedValue("ready");

    const waited = waitFor("the certificate", attempt);
    await vi.advanceTimersByTimeAsync(START_RETRY_MS);
    expect(startupView()).toEqual({
      ready: false,
      waiting_for: "the certificate",
    });
    await vi.advanceTimersByTimeAsync(START_RETRY_MS);

    await expect(waited).resolves.toBe("ready");
    expect(attempt).toHaveBeenCalledTimes(3);
    expect(startupView().waiting_for).toBeUndefined();
    expect(logger.warn).toHaveBeenCalledTimes(1);
    expect(logger.warn.mock.calls[0][0]).toEqual({
      waiting_for: "the certificate",
      reason: "ENOENT: cert.pem",
      limit_seconds: START_WAIT_LIMIT_MS / 1_000,
    });
  });

  it("gives up at its limit, naming what was not ready and why", async () => {
    const waited = waitFor("Temporal", async () => {
      throw new Error("connection refused");
    });
    const outcome = expect(waited).rejects.toThrow(
      `Temporal was not ready within ${START_WAIT_LIMIT_MS / 1_000} s: connection refused`,
    );
    await vi.advanceTimersByTimeAsync(START_WAIT_LIMIT_MS + START_RETRY_MS);
    await outcome;
  });
});
