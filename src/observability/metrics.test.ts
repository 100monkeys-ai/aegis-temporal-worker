import { beforeEach, describe, expect, it, vi } from "vitest";

describe("aegis_temporal_worker_ready", () => {
  beforeEach(() => {
    vi.resetModules();
    vi.stubEnv("DATABASE_URL", "postgresql://aegis:aegis@localhost:5432/aegis");
  });

  // zaru ITEM-1866: the metrics port opens before the worker is ready, so a
  // scrape that is answered does not say the worker takes work.
  it("is 0 until the worker takes work, then 1", async () => {
    const { register } = await import("./metrics.js");
    const { markReady } = await import("../startup.js");

    expect(await register.metrics()).toContain(
      "\naegis_temporal_worker_ready 0",
    );
    markReady();
    expect(await register.metrics()).toContain(
      "\naegis_temporal_worker_ready 1",
    );
  });
});
