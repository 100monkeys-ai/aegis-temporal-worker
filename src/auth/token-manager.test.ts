import { afterEach, describe, expect, it, vi } from "vitest";

describe("getServiceToken", () => {
  it("resolves to no token, without throwing at import, when no service account is configured", async () => {
    vi.resetModules();

    process.env.DATABASE_URL =
      "postgresql://temporal:temporal@localhost:5432/aegis";
    delete process.env.KEYCLOAK_HOST;
    delete process.env.KEYCLOAK_SYSTEM_REALM;
    delete process.env.KEYCLOAK_CLIENT_ID;
    delete process.env.KEYCLOAK_CLIENT_SECRET;

    // Importing must not throw: the worker starts without Keycloak.
    const { getServiceToken } = await import("./token-manager.js");

    // The `aegis init` stack has no Keycloak and its orchestrator has no
    // `spec.iam`, so the call goes out without a token rather than failing.
    await expect(getServiceToken()).resolves.toBeUndefined();
  });
});

/**
 * A Keycloak token endpoint that accepts the connection and never answers
 * must not hold the caller: every activity that calls the orchestrator asks
 * for a token first, and an unbounded wait here held a run's first
 * publishEventActivity to its ten-minute start-to-close, its 30 s publish
 * timeout never reached (execution eea94d78, 2026-12-19; five more runs on
 * 2026-12-18).
 */
describe("getServiceToken against a Keycloak that never answers", () => {
  afterEach(() => {
    vi.useRealTimers();
    vi.unstubAllGlobals();
    delete process.env.KEYCLOAK_HOST;
    delete process.env.KEYCLOAK_SYSTEM_REALM;
    delete process.env.KEYCLOAK_CLIENT_ID;
    delete process.env.KEYCLOAK_CLIENT_SECRET;
  });

  async function loadWithServiceAccount() {
    vi.resetModules();
    process.env.DATABASE_URL =
      "postgresql://temporal:temporal@localhost:5432/aegis";
    process.env.KEYCLOAK_HOST = "http://aegis-iam:8180";
    process.env.KEYCLOAK_SYSTEM_REALM = "aegis-system";
    process.env.KEYCLOAK_CLIENT_ID = "aegis-temporal-worker";
    process.env.KEYCLOAK_CLIENT_SECRET = "test-secret";
    return import("./token-manager.js");
  }

  /** A fetch that settles only when its request is aborted, as a stuck connection does. */
  function stubSilentFetch() {
    const fetchMock = vi.fn(
      (_url: string, init: RequestInit) =>
        new Promise<Response>((_resolve, reject) => {
          init.signal?.addEventListener("abort", () =>
            reject(init.signal?.reason),
          );
        }),
    );
    vi.stubGlobal("fetch", fetchMock);
    return fetchMock;
  }

  it("gives up on its own deadline and throws, naming the token endpoint", async () => {
    vi.useFakeTimers();
    const { getServiceToken, KEYCLOAK_TOKEN_TIMEOUT_MS } =
      await loadWithServiceAccount();
    stubSilentFetch();

    const outcome = getServiceToken().then(
      () => "resolved",
      (error: unknown) => error,
    );
    await vi.advanceTimersByTimeAsync(KEYCLOAK_TOKEN_TIMEOUT_MS);

    expect(KEYCLOAK_TOKEN_TIMEOUT_MS).toBeLessThanOrEqual(15_000);
    const error = await outcome;
    expect(error).toBeInstanceOf(Error);
    expect(String((error as Error).message)).toMatch(
      /Keycloak token endpoint did not answer within/,
    );
  });

  it("stops at once when the caller's signal aborts", async () => {
    const { getServiceToken } = await loadWithServiceAccount();
    stubSilentFetch();
    const controller = new AbortController();

    const outcome = getServiceToken(controller.signal).then(
      () => "resolved",
      (error: unknown) => error,
    );
    controller.abort(new Error("the caller's deadline"));

    const error = await outcome;
    expect(error).toBeInstanceOf(Error);
    expect((error as Error).message).toBe("the caller's deadline");
  });
});
