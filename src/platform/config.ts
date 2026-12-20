/**
 * Where the worker reaches the orchestrator's platform listener, and how it
 * gets its platform certificate (AEGIS ADR-171 Update U3).
 *
 * Nothing here has a default: a worker that cannot publish a run's events
 * must not start, so a missing setting stops it, naming the variable.
 */

export type PlatformCertificates =
  | {
      /** The compose stack: the runtime writes cert.pem, key.pem and ca.pem into `dir`. */
      mode: "volume";
      dir: string;
    }
  | {
      /** Kubernetes: the pod's service-account token, reviewed by the orchestrator. */
      mode: "token_review";
      /** The platform trust bundle, mounted by the deployment. */
      trustBundlePath: string;
      serviceAccountTokenPath: string;
    };

export interface PlatformConfig {
  /** host:port of the orchestrator's platform listener. */
  url: string;
  certificates: PlatformCertificates;
}

/** The SAN the orchestrator's platform certificate names. */
export const ORCHESTRATOR_SAN = "spiffe://aegis/platform/orchestrator";

export const SERVICE_ACCOUNT_TOKEN_PATH =
  "/var/run/secrets/kubernetes.io/serviceaccount/token";

export class PlatformConfigError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "PlatformConfigError";
  }
}

function required(env: NodeJS.ProcessEnv, name: string, why: string): string {
  const value = env[name]?.trim();
  if (!value) {
    throw new PlatformConfigError(
      `${name} is not set: ${why}; the worker does not start without it`,
    );
  }
  return value;
}

export function platformConfigFromEnv(
  env: NodeJS.ProcessEnv = process.env,
): PlatformConfig {
  const url = required(
    env,
    "AEGIS_PLATFORM_URL",
    "it names the orchestrator's platform listener (host:port), where the worker publishes run events",
  );
  const mode = required(
    env,
    "AEGIS_PLATFORM_CERTIFICATES",
    "it says how the worker gets its platform certificate (volume or token_review)",
  );
  switch (mode) {
    case "volume":
      return {
        url,
        certificates: {
          mode,
          dir: required(
            env,
            "AEGIS_PLATFORM_CERT_DIR",
            "it names the volume the runtime writes the worker's certificate into",
          ),
        },
      };
    case "token_review":
      return {
        url,
        certificates: {
          mode,
          trustBundlePath: required(
            env,
            "AEGIS_PLATFORM_TRUST_BUNDLE",
            "it names the platform CA's root, which the worker checks the orchestrator against before sending its service-account token",
          ),
          serviceAccountTokenPath:
            env.AEGIS_PLATFORM_SERVICE_ACCOUNT_TOKEN?.trim() ||
            SERVICE_ACCOUNT_TOKEN_PATH,
        },
      };
    default:
      throw new PlatformConfigError(
        `AEGIS_PLATFORM_CERTIFICATES is ${JSON.stringify(mode)}: it is volume or token_review`,
      );
  }
}
