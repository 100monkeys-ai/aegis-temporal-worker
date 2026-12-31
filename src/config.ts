/**
 * AEGIS Temporal Worker Configuration
 * Loads environment variables and provides typed config
 */

import dotenv from "dotenv";
import { z } from "zod";

dotenv.config();

const configSchema = z.object({
  temporal: z.object({
    address: z.string().default("localhost:7233"),
    namespace: z.string().default("default"),
    taskQueue: z.string().default("aegis-agents"),
    // The node this worker runs beside (its core's spec.node.id): it also
    // polls `<taskQueue>@<nodeId>`, the queue of its node's own (AEGIS ADR-174
    // D6). Unset or empty, it polls the run's queue alone.
    nodeId: z.string().optional(),
    // The tenant this worker's node builds images for (its core's
    // spec.image_builds.tenant): it also answers which build host takes a
    // run's image builds. Unset or empty, its node is no build host.
    imageBuildsTenant: z.string().optional(),
    // TLS to Temporal, showing the worker's platform certificate (AEGIS
    // ADR-171). Absent, the connection is plaintext.
    tls: z
      .object({
        // The CA Temporal's certificate is checked against, PEM.
        caCertPath: z.string(),
        // The name on that certificate, when it is not the address's host.
        serverName: z.string().optional(),
      })
      .optional(),
  }),
  database: z.object({
    url: z.string(),
  }),
  grpc: z.object({
    runtimeUrl: z.string().default("localhost:50051"),
    // The channel to the orchestrator. A replaced orchestrator pod leaves the
    // old connection silent (no FIN, no RST): only an HTTP/2 PING that goes
    // unanswered for keepaliveTimeoutMs reveals it, keepaliveTimeMs after the
    // last answered one, with or without calls in flight.
    keepaliveTimeMs: z.coerce.number().int().positive().default(10_000),
    keepaliveTimeoutMs: z.coerce.number().int().positive().default(5_000),
    // The longest wait between two reconnection attempts, and between two
    // lookups of runtimeUrl's name, while the orchestrator is unreachable
    // (grpc-js defaults: 120 s and 30 s).
    maxReconnectBackoffMs: z.coerce.number().int().positive().default(5_000),
    dnsMinTimeBetweenResolutionsMs: z.coerce
      .number()
      .int()
      .positive()
      .default(5_000),
    // How long a call waits for a connection before it fails as UNAVAILABLE,
    // an error Temporal retries.
    connectTimeoutMs: z.coerce.number().int().positive().default(60_000),
  }),
  http: z.object({
    port: z.coerce.number().default(3000),
    host: z.string().default("0.0.0.0"),
  }),
  worker: z.object({
    maxConcurrentActivityTaskExecutions: z.coerce.number().default(100),
    maxConcurrentWorkflowTaskExecutions: z.coerce.number().default(100),
  }),
  logging: z.object({
    level: z.enum(["trace", "debug", "info", "warn", "error"]).default("info"),
  }),
  nodeEnv: z.enum(["development", "production", "test"]).default("development"),
  // Absent when the stack runs without Keycloak (`aegis init` deploys none):
  // the worker then starts, and getServiceToken fails at the call instead.
  serviceAccount: z
    .object({
      keycloakHost: z.string(),
      realm: z.string(),
      clientId: z.string(),
      clientSecret: z.string(),
    })
    .optional(),
});

export type Config = z.infer<typeof configSchema>;
export type TemporalTls = NonNullable<Config["temporal"]["tls"]>;

export const SERVICE_ACCOUNT_VARS = [
  "KEYCLOAK_HOST",
  "KEYCLOAK_SYSTEM_REALM",
  "KEYCLOAK_CLIENT_ID",
  "KEYCLOAK_CLIENT_SECRET",
] as const;

/**
 * The four service-account variables are read together or not at all. None
 * set means no service account; some set is a misconfiguration named here,
 * because a Zod path such as `serviceAccount.realm` does not tell an operator
 * which variable to set.
 */
function serviceAccountFromEnv(): Config["serviceAccount"] {
  const missing = SERVICE_ACCOUNT_VARS.filter((name) => !process.env[name]);
  if (missing.length === SERVICE_ACCOUNT_VARS.length) return undefined;
  if (missing.length > 0) {
    throw new Error(
      `${SERVICE_ACCOUNT_VARS.join(", ")} are set together or not at all; missing: ${missing.join(", ")}`,
    );
  }
  return {
    keycloakHost: process.env.KEYCLOAK_HOST as string,
    realm: process.env.KEYCLOAK_SYSTEM_REALM as string,
    clientId: process.env.KEYCLOAK_CLIENT_ID as string,
    clientSecret: process.env.KEYCLOAK_CLIENT_SECRET as string,
  };
}

/** An unset variable renders as an empty one in the compose stack. */
function temporalTlsFromEnv(): Config["temporal"]["tls"] {
  const caCertPath = process.env.TEMPORAL_TLS_CA_CERT?.trim();
  const serverName = process.env.TEMPORAL_TLS_SERVER_NAME?.trim();
  if (!caCertPath) {
    if (!serverName) return undefined;
    throw new Error(
      "TEMPORAL_TLS_SERVER_NAME is set without TEMPORAL_TLS_CA_CERT: the connection to Temporal would be plaintext",
    );
  }
  return { caCertPath, ...(serverName ? { serverName } : {}) };
}

function loadConfig(): Config {
  return configSchema.parse({
    temporal: {
      address: process.env.TEMPORAL_ADDRESS,
      namespace: process.env.TEMPORAL_NAMESPACE,
      taskQueue: process.env.TEMPORAL_TASK_QUEUE,
      nodeId: process.env.AEGIS_NODE_ID,
      imageBuildsTenant: process.env.AEGIS_IMAGE_BUILDS_TENANT,
      tls: temporalTlsFromEnv(),
    },
    database: {
      url: process.env.DATABASE_URL,
    },
    grpc: {
      runtimeUrl: process.env.AEGIS_RUNTIME_GRPC_URL,
      keepaliveTimeMs: process.env.AEGIS_RUNTIME_GRPC_KEEPALIVE_TIME_MS,
      keepaliveTimeoutMs: process.env.AEGIS_RUNTIME_GRPC_KEEPALIVE_TIMEOUT_MS,
      maxReconnectBackoffMs:
        process.env.AEGIS_RUNTIME_GRPC_MAX_RECONNECT_BACKOFF_MS,
      dnsMinTimeBetweenResolutionsMs:
        process.env.AEGIS_RUNTIME_GRPC_DNS_MIN_TIME_BETWEEN_RESOLUTIONS_MS,
      connectTimeoutMs: process.env.AEGIS_RUNTIME_GRPC_CONNECT_TIMEOUT_MS,
    },
    http: {
      port: process.env.HTTP_PORT,
      host: process.env.HTTP_HOST,
    },
    worker: {
      maxConcurrentActivityTaskExecutions:
        process.env.MAX_CONCURRENT_ACTIVITY_TASK_EXECUTIONS,
      maxConcurrentWorkflowTaskExecutions:
        process.env.MAX_CONCURRENT_WORKFLOW_TASK_EXECUTIONS,
    },
    logging: {
      level: process.env.LOG_LEVEL,
    },
    nodeEnv: process.env.NODE_ENV,
    serviceAccount: serviceAccountFromEnv(),
  });
}

let _config: Config | undefined;
export const config: Config = new Proxy({} as Config, {
  get(_target, prop) {
    if (!_config) _config = loadConfig();
    return (_config as any)[prop];
  },
});
