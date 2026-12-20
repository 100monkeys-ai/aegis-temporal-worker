import { describe, expect, it } from "vitest";
import { platformConfigFromEnv } from "./config.js";

/**
 * A worker that cannot publish a run's events must not start: every
 * platform setting is required, and a missing one is named.
 */
describe("platformConfigFromEnv", () => {
  it("reads the compose stack's volume", () => {
    expect(
      platformConfigFromEnv({
        AEGIS_PLATFORM_URL: "aegis-runtime:50057",
        AEGIS_PLATFORM_CERTIFICATES: "volume",
        AEGIS_PLATFORM_CERT_DIR: "/app/platform",
      }),
    ).toEqual({
      url: "aegis-runtime:50057",
      certificates: { mode: "volume", dir: "/app/platform" },
    });
  });

  it("reads Kubernetes' TokenReview, with the pod's token where Kubernetes mounts it", () => {
    expect(
      platformConfigFromEnv({
        AEGIS_PLATFORM_URL: "aegis-orchestrator:50057",
        AEGIS_PLATFORM_CERTIFICATES: "token_review",
        AEGIS_PLATFORM_TRUST_BUNDLE: "/etc/aegis-platform/ca.pem",
      }),
    ).toEqual({
      url: "aegis-orchestrator:50057",
      certificates: {
        mode: "token_review",
        trustBundlePath: "/etc/aegis-platform/ca.pem",
        serviceAccountTokenPath:
          "/var/run/secrets/kubernetes.io/serviceaccount/token",
      },
    });
  });

  it.each([
    [{}, "AEGIS_PLATFORM_URL is not set"],
    [{ AEGIS_PLATFORM_URL: "a:1" }, "AEGIS_PLATFORM_CERTIFICATES is not set"],
    [
      { AEGIS_PLATFORM_URL: "a:1", AEGIS_PLATFORM_CERTIFICATES: "volume" },
      "AEGIS_PLATFORM_CERT_DIR is not set",
    ],
    [
      {
        AEGIS_PLATFORM_URL: "a:1",
        AEGIS_PLATFORM_CERTIFICATES: "token_review",
      },
      "AEGIS_PLATFORM_TRUST_BUNDLE is not set",
    ],
    [
      { AEGIS_PLATFORM_URL: "a:1", AEGIS_PLATFORM_CERTIFICATES: "keycloak" },
      'AEGIS_PLATFORM_CERTIFICATES is "keycloak": it is volume or token_review',
    ],
  ])("refuses %j", (env, says) => {
    expect(() => platformConfigFromEnv(env)).toThrow(says);
  });
});
