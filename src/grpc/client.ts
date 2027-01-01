/**
 * gRPC Client for AEGIS Runtime
 * Calls back to Rust ExecutionService, ValidationService, CortexService
 */

import * as grpc from "@grpc/grpc-js";
import * as protoLoader from "@grpc/proto-loader";
import { config } from "../config.js";
import { logger } from "../logger.js";
import { getServiceToken } from "../auth/token-manager.js";
import { bearerHeaders } from "../auth/bearer.js";
import { PROTO_LOADER_OPTIONS, PROTO_PATH } from "./proto-options.js";
import type {
  ExecuteAgentRequest,
  ExecutionEvent,
  ValidateRequest,
  ValidateResponse,
  QueryCortexRequest,
  QueryCortexResponse,
  StoreCortexPatternRequest,
  StoreCortexPatternResponse,
  StoreTrajectoryPatternRequest,
  StoreTrajectoryPatternResponse,
  ExecuteContainerRunRequest,
  ExecuteContainerRunResponse,
  StartStateServicesRequest,
  StopStateServicesRequest,
  InvokeOutputHandlerRequest,
  InvokeOutputHandlerResponse,
  RunRepositoryActionRequest,
  RunRepositoryActionResponse,
  RunImageGenerateRequest,
  RunImageGenerateResponse,
  RunHostActionRequest,
  RunHostActionResponse,
  RunImageBuildRequest,
  RunImageBuildResponse,
} from "../types.js";

// Load protobuf definition
const packageDefinition = protoLoader.loadSync(
  PROTO_PATH,
  PROTO_LOADER_OPTIONS,
);

const aegisProto = grpc.loadPackageDefinition(packageDefinition) as any;

const TERMINAL_EVENT_TYPES = new Set<ExecutionEvent["event_type"]>([
  "ExecutionCompleted",
  "ExecutionFailed",
]);

const TERMINAL_STATUSES = new Set(["completed", "failed", "cancelled"]);

const EXECUTION_FALLBACK_IDLE_MS = Number.parseInt(
  process.env.AEGIS_EXECUTION_FALLBACK_IDLE_MS ?? "5000",
  10,
);

const EXECUTION_FALLBACK_POLL_MS = Number.parseInt(
  process.env.AEGIS_EXECUTION_FALLBACK_POLL_MS ?? "1000",
  10,
);

const EXECUTION_FALLBACK_MAX_POLL_MS = Number.parseInt(
  process.env.AEGIS_EXECUTION_FALLBACK_MAX_POLL_MS ?? "30000",
  10,
);

/**
 * An upper bound on status polls, only when it is set explicitly (tests set
 * it). Unset, the polling runs to the run's deadline.
 */
const EXECUTION_FALLBACK_MAX_RETRIES = process.env
  .AEGIS_EXECUTION_FALLBACK_MAX_RETRIES
  ? Number.parseInt(process.env.AEGIS_EXECUTION_FALLBACK_MAX_RETRIES, 10)
  : undefined;

/**
 * The time past the step's own timeout the status polling waits for the run
 * to reach a terminal state. Past it, the step fails and the run is cancelled.
 */
export const EXECUTION_FALLBACK_DEADLINE_MARGIN_MS = 60_000;

interface PersistedExecutionStatusResponse {
  status?: string;
  error?: string | null;
}

/** A run's persisted status, lower case, and its own error once it has ended. */
interface PersistedExecutionStatus {
  status: string | null;
  error?: string;
}

function executionStatusUrl(executionId: string): string {
  const orchestratorUrl =
    process.env.AEGIS_ORCHESTRATOR_URL || "http://localhost:8088";
  return `${orchestratorUrl}/v1/executions/${encodeURIComponent(executionId)}`;
}

/**
 * Ask the orchestrator to cancel an agent run (`POST /v1/executions/{id}/cancel`).
 * The worker's service account names the run's tenant in `X-Tenant-Id`, as the
 * status read does. Throws when the orchestrator does not answer 2xx; the
 * caller decides whether a refused cancel matters.
 */
export async function cancelAgentExecution(
  executionId: string,
  tenantId?: string,
): Promise<void> {
  const token = await getServiceToken();
  const headers: Record<string, string> = bearerHeaders(token);
  if (tenantId) {
    headers["X-Tenant-Id"] = tenantId;
  }
  const resp = await fetch(`${executionStatusUrl(executionId)}/cancel`, {
    method: "POST",
    headers,
  });
  if (!resp.ok) {
    throw new Error(
      `The orchestrator refused to cancel execution ${executionId} (HTTP ${resp.status})`,
    );
  }
}

/**
 * What the caller of executeAgent learns while the run's stream lives, and how
 * it ends the stream early.
 */
export interface ExecuteAgentHooks {
  /** The stream's ExecutionStarted arrived: the orchestrator has begun the run. */
  onRunBegun?: () => void;
  /** The run's own execution id, from the first event that carries it. */
  onRunId?: (executionId: string) => void;
  /** Aborting ends the stream and rejects the call; the run is not cancelled. */
  signal?: AbortSignal;
  /**
   * The step's configured timeout in ms, as the caller knows it (the agent
   * activity's start-to-close). Without it, the request's timeout_seconds.
   * The status polling runs until this plus 60 s from the call's start.
   */
  stepTimeoutMs?: number;
}

/**
 * The persisted status of a run (`GET /v1/executions/{id}`). Once the run has
 * ended the record also names its own error beside its status; that error is
 * the run's, and becomes the reason a synthesized failure carries. An `error`
 * with no status is the route refusing the read (the run not found), never the
 * run's end, so it throws and the poll tries again.
 */
async function fetchPersistedExecutionStatus(
  executionId: string,
  tenantId?: string,
): Promise<PersistedExecutionStatus> {
  const token = await getServiceToken();
  // The service account reads in aegis-system unless it names the tenant the
  // execution belongs to, as ExecuteAgent's metadata does.
  const headers: Record<string, string> = bearerHeaders(token);
  if (tenantId) {
    headers["X-Tenant-Id"] = tenantId;
  }
  const resp = await fetch(executionStatusUrl(executionId), { headers });
  if (!resp.ok) {
    throw new Error(
      `Failed to fetch execution ${executionId} status (HTTP ${resp.status})`,
    );
  }

  const payload = (await resp.json()) as PersistedExecutionStatusResponse;
  const status =
    typeof payload.status === "string" ? payload.status.toLowerCase() : null;
  if (status === null && payload.error) {
    throw new Error(payload.error);
  }

  return {
    status,
    ...(typeof payload.error === "string" && payload.error.length > 0
      ? { error: payload.error }
      : {}),
  };
}

/** What the events of a run have told so far: only what its end may need. */
class RunSoFar {
  /** How many events came. */
  eventCount = 0;
  highestIteration = 0;
  latestOutput: string | undefined;
  latestFailureReason: string | undefined;

  add(event: ExecutionEvent): void {
    this.eventCount += 1;
    this.highestIteration = Math.max(
      this.highestIteration,
      event.iteration_number ?? 0,
    );
    this.latestOutput = event.final_output || event.output || this.latestOutput;
    this.latestFailureReason =
      event.reason || event.error_message || this.latestFailureReason;
  }
}

function synthesizeTerminalEvent(
  status: string,
  executionId: string,
  run: RunSoFar,
  persistedError?: string,
): ExecutionEvent | null {
  const timestamp = new Date().toISOString();
  const totalIterations = run.highestIteration;

  switch (status) {
    case "completed":
      return {
        event_type: "ExecutionCompleted",
        execution_id: executionId,
        timestamp,
        final_output: run.latestOutput,
        total_iterations: totalIterations,
      };
    case "failed":
      return {
        event_type: "ExecutionFailed",
        execution_id: executionId,
        timestamp,
        reason:
          persistedError ??
          run.latestFailureReason ??
          "Execution reached persisted failed state",
        total_iterations: totalIterations,
      };
    case "cancelled":
      return {
        event_type: "ExecutionFailed",
        execution_id: executionId,
        timestamp,
        reason:
          persistedError ??
          run.latestFailureReason ??
          "Execution reached persisted cancelled state",
        total_iterations: totalIterations,
      };
    default:
      return null;
  }
}

/** How the channel to the orchestrator finds a dead connection and a new one. */
export interface RuntimeChannelSettings {
  keepaliveTimeMs: number;
  keepaliveTimeoutMs: number;
  maxReconnectBackoffMs: number;
  dnsMinTimeBetweenResolutionsMs: number;
  connectTimeoutMs: number;
}

/**
 * A replaced orchestrator pod leaves the old connection silent, and grpc-js
 * keeps sending calls on it until the kernel gives up (about 15 minutes).
 * Keepalive pings, sent also while no call is open, end it within
 * keepaliveTimeMs + keepaliveTimeoutMs; every call on it then fails as
 * UNAVAILABLE. Reconnection and the lookup of the name's new address are
 * retried at most every maxReconnectBackoffMs / dnsMinTimeBetweenResolutionsMs
 * (grpc-js defaults: 120 s and 30 s).
 */
function runtimeChannelOptions(
  settings: RuntimeChannelSettings,
): grpc.ChannelOptions {
  return {
    "grpc.keepalive_time_ms": settings.keepaliveTimeMs,
    "grpc.keepalive_timeout_ms": settings.keepaliveTimeoutMs,
    "grpc.keepalive_permit_without_calls": 1,
    "grpc.max_reconnect_backoff_ms": settings.maxReconnectBackoffMs,
    "grpc.dns_min_time_between_resolutions_ms":
      settings.dnsMinTimeBetweenResolutionsMs,
    "grpc.use_local_subchannel_pool": 1,
  };
}

// Create gRPC client
class AegisRuntimeClient {
  private client: any;
  private readonly serverAddress: string;
  private readonly settings: RuntimeChannelSettings;
  private readonly connectTimeoutMs: number;

  constructor(serverAddress: string, settings: RuntimeChannelSettings) {
    this.serverAddress = serverAddress;
    this.settings = settings;
    this.connectTimeoutMs = settings.connectTimeoutMs;
    this.client = this.newChannel();
    logger.info({ server_address: serverAddress }, "gRPC client initialized");
  }

  /** A new channel to the orchestrator, which resolves serverAddress afresh. */
  private newChannel(): any {
    // Package name is aegis.runtime.v1
    return new aegisProto.aegis.runtime.v1.AegisRuntime(
      this.serverAddress,
      grpc.credentials.createInsecure(),
      runtimeChannelOptions(this.settings),
    );
  }

  /**
   * Wait for a connection to the orchestrator, at most connectTimeoutMs.
   * grpc-js has no connect timeout of its own, and without this a call made
   * while the orchestrator is restarting fails at once; with it the call goes
   * out as soon as the new orchestrator answers, or fails as UNAVAILABLE, an
   * error Temporal retries.
   *
   * A channel that found no connection in connectTimeoutMs is closed and
   * replaced before the call fails, so the retry goes out on a new channel
   * that resolves the name again. A kept channel can stay stuck on a vanished
   * address: on 2026-10-11 the worker's channel failed every call for hours
   * through five orchestrator replacements while the name resolved to the new
   * address, and a fresh process connected on its first call. The channel
   * options give each channel its own subchannel pool, so a new channel does
   * not take over a stuck subchannel from grpc-js's process-wide pool.
   */
  private waitForChannel(method: string): Promise<void> {
    const channel = this.client;
    return new Promise((resolve, reject) => {
      channel.waitForReady(
        Date.now() + this.connectTimeoutMs,
        (error?: Error) => {
          if (!error) {
            resolve();
            return;
          }
          const details = `${method}: no connection to the orchestrator at ${this.serverAddress} within ${this.connectTimeoutMs} ms (${error.message})`;
          logger.error({ method }, details);
          // Calls waiting at once on one stuck channel replace it once.
          if (this.client === channel) {
            channel.close();
            this.client = this.newChannel();
            logger.warn(
              { method, server_address: this.serverAddress },
              "gRPC channel replaced: the next call opens a new connection and resolves the orchestrator's name again",
            );
          }
          reject(
            Object.assign(new Error(`14 UNAVAILABLE: ${details}`), {
              code: grpc.status.UNAVAILABLE,
              details,
            }),
          );
        },
      );
    });
  }

  /**
   * Execute an agent (streaming response for real-time events). The answer
   * holds the run's final event alone.
   */
  async executeAgent(
    request: ExecuteAgentRequest,
    hooks: ExecuteAgentHooks = {},
  ): Promise<ExecutionEvent[]> {
    const stepTimeoutMs =
      hooks.stepTimeoutMs ??
      (request.timeout_seconds ? request.timeout_seconds * 1000 : undefined);
    if (!stepTimeoutMs || stepTimeoutMs <= 0) {
      throw new Error(
        "ExecuteAgent needs the step's timeout (hooks.stepTimeoutMs or timeout_seconds) to bound its status polling",
      );
    }
    const deadlineMs =
      Date.now() + stepTimeoutMs + EXECUTION_FALLBACK_DEADLINE_MARGIN_MS;

    const token = await getServiceToken();
    const metadata = new grpc.Metadata();
    if (token) metadata.add("authorization", `Bearer ${token}`);
    if (request.tenant_id) {
      metadata.add("x-tenant-id", request.tenant_id);
    }

    await this.waitForChannel("ExecuteAgent");

    return new Promise((resolve, reject) => {
      const run = new RunSoFar();
      let settled = false;
      let executionId: string | undefined;
      let idleTimer: ReturnType<typeof setTimeout> | undefined;
      let pollTimer: ReturnType<typeof setTimeout> | undefined;
      let fallbackPollInFlight = false;

      const call = this.client.ExecuteAgent(request, metadata);

      const onAbort = () => {
        if (settled) {
          return;
        }
        settled = true;
        cleanup();
        logger.warn(
          { execution_id: executionId },
          "ExecuteAgent stream ended by the caller before the run's end",
        );
        reject(
          new Error(
            `ExecuteAgent stream ended by the caller before the run's end (execution ${executionId ?? "unknown"})`,
          ),
        );
      };

      const cleanup = () => {
        if (idleTimer) {
          clearTimeout(idleTimer);
          idleTimer = undefined;
        }
        if (pollTimer) {
          clearTimeout(pollTimer);
          pollTimer = undefined;
        }
        call.removeAllListeners("data");
        call.removeAllListeners("end");
        call.removeAllListeners("error");
        // The call is settled, but its stream lives on until it ends: an
        // 'error' it emits with no listener would end the process. Keep a
        // listener for whatever arrives, and cancel the stream (which itself
        // ends it with a CANCELLED error). The orchestrator only stops
        // forwarding events; the execution is not cancelled by this.
        call.on("error", (error: Error & { code?: number }) => {
          logger.debug(
            {
              code: error.code,
              error: error.message,
              execution_id: executionId,
            },
            "ExecuteAgent stream ended after the call settled",
          );
        });
        call.cancel();
        hooks.signal?.removeEventListener("abort", onAbort);
      };

      const settleWith = (
        finalEvent: ExecutionEvent,
        logMessage: string,
        logLevel: "info" | "error" = "info",
      ) => {
        if (settled) {
          return;
        }

        settled = true;
        cleanup();

        logger[logLevel](
          {
            event_type: finalEvent.event_type,
            event_count: run.eventCount,
            execution_id: finalEvent.execution_id,
            reason: finalEvent.reason ?? undefined,
          },
          logMessage,
        );
        resolve([finalEvent]);
      };

      const scheduleFallbackProbe = () => {
        if (settled || !executionId || idleTimer) {
          return;
        }

        idleTimer = setTimeout(() => {
          idleTimer = undefined;
          void probePersistedTerminalState("idle_timeout");
        }, EXECUTION_FALLBACK_IDLE_MS);
      };

      let pollAttempt = 0;

      /**
       * Settle the step failed: the persisted status never became terminal.
       * Past the run's deadline, the orchestrator is first asked to cancel
       * the run, so that no run outlives its failed step.
       */
      const settlePollingExhausted = (reason: string, cancelRun: boolean) => {
        if (settled || !executionId) {
          return;
        }
        const runId = executionId;
        const finalEvent: ExecutionEvent = {
          event_type: "ExecutionFailed",
          execution_id: runId,
          timestamp: new Date().toISOString(),
          reason,
          total_iterations: run.highestIteration,
        };
        if (!cancelRun) {
          settleWith(
            finalEvent,
            "Agent execution failed: status polling exhausted",
            "error",
          );
          return;
        }
        // Settled from here: nothing else may settle the call meanwhile.
        settled = true;
        cleanup();
        void cancelAgentExecution(runId, request.tenant_id)
          .then(
            () =>
              logger.warn(
                { execution_id: runId },
                "Asked the orchestrator to cancel the agent run past its deadline",
              ),
            (error: unknown) =>
              logger.error(
                {
                  execution_id: runId,
                  error: error instanceof Error ? error.message : String(error),
                },
                "The orchestrator did not cancel the agent run past its deadline",
              ),
          )
          .finally(() => {
            logger.error(
              { execution_id: runId, event_count: run.eventCount, reason },
              "Agent execution failed: status polling exhausted",
            );
            resolve([finalEvent]);
          });
      };

      const scheduleNextPoll = () => {
        if (settled || !executionId || pollTimer) {
          return;
        }

        if (
          EXECUTION_FALLBACK_MAX_RETRIES !== undefined &&
          pollAttempt >= EXECUTION_FALLBACK_MAX_RETRIES
        ) {
          settlePollingExhausted(
            `Execution status polling exhausted after ${pollAttempt} attempts`,
            false,
          );
          return;
        }

        const untilDeadlineMs = deadlineMs - Date.now();
        if (untilDeadlineMs <= 0) {
          settlePollingExhausted(
            `Execution status polling exhausted at the run's deadline ${new Date(deadlineMs).toISOString()} (the step's timeout of ${stepTimeoutMs / 1000} s plus ${EXECUTION_FALLBACK_DEADLINE_MARGIN_MS / 1000} s) with no terminal state after ${pollAttempt} polls`,
            true,
          );
          return;
        }

        // Exponential backoff: base * 2^attempt, capped at max, and the last
        // poll at the deadline itself.
        const backoffMs = Math.min(
          EXECUTION_FALLBACK_POLL_MS * Math.pow(2, pollAttempt),
          EXECUTION_FALLBACK_MAX_POLL_MS,
          untilDeadlineMs,
        );

        pollTimer = setTimeout(() => {
          pollTimer = undefined;
          void probePersistedTerminalState("poll_retry");
        }, backoffMs);
      };

      const probePersistedTerminalState = async (trigger: string) => {
        if (settled || !executionId || fallbackPollInFlight) {
          return;
        }

        fallbackPollInFlight = true;
        pollAttempt++;

        try {
          const { status, error } = await fetchPersistedExecutionStatus(
            executionId,
            request.tenant_id,
          );
          if (status && TERMINAL_STATUSES.has(status)) {
            const synthesizedEvent = synthesizeTerminalEvent(
              status,
              executionId,
              run,
              error,
            );

            if (synthesizedEvent) {
              settleWith(
                synthesizedEvent,
                "Agent execution resolved from persisted terminal state",
                synthesizedEvent.event_type === "ExecutionFailed"
                  ? "error"
                  : "info",
              );
              return;
            }
          }

          logger.debug(
            {
              execution_id: executionId,
              status,
              trigger,
              poll_attempt: pollAttempt,
            },
            "Persisted execution state not terminal yet",
          );
          scheduleNextPoll();
        } catch (err) {
          logger.warn(
            {
              error: err instanceof Error ? err.message : String(err),
              execution_id: executionId,
              trigger,
              poll_attempt: pollAttempt,
            },
            "Failed to fetch persisted execution status",
          );
          scheduleNextPoll();
        } finally {
          fallbackPollInFlight = false;
        }
      };

      call.on("data", (rawEvent: any) => {
        // The proto uses `oneof event` which @grpc/proto-loader decodes as:
        // { event: 'execution_completed', execution_completed: { ... } }
        // Map it to the flat ExecutionEvent interface expected by activities.
        const eventCase: string = rawEvent.event ?? "";
        const inner: any = rawEvent[eventCase] ?? {};

        // Convert snake_case oneof case name to PascalCase event_type
        // e.g. 'execution_completed' → 'ExecutionCompleted'
        const eventType = eventCase
          .split("_")
          .map((w: string) => w.charAt(0).toUpperCase() + w.slice(1))
          .join("") as ExecutionEvent["event_type"];

        const event: ExecutionEvent = {
          event_type: eventType,
          execution_id: inner.execution_id ?? "",
          timestamp:
            inner.started_at ??
            inner.completed_at ??
            inner.failed_at ??
            inner.applied_at ??
            new Date().toISOString(),
          iteration_number: inner.iteration_number,
          action: inner.action,
          output: inner.output,
          error_message: inner.error?.message,
          code_diff: inner.code_diff,
          final_output: inner.final_output,
          reason: inner.reason,
          total_iterations: inner.total_iterations,
        };

        logger.debug(
          { event_type: event.event_type },
          "Received execution event",
        );
        run.add(event);
        if (event.event_type === "ExecutionStarted") {
          // ExecutionStarted is sent before the orchestrator has made the
          // run, and its execution_id is a placeholder no read can find; the
          // run's own id comes with the events after it.
          hooks.onRunBegun?.();
        } else if (event.execution_id && event.execution_id !== executionId) {
          executionId = event.execution_id;
          hooks.onRunId?.(executionId);
        }

        if (TERMINAL_EVENT_TYPES.has(event.event_type)) {
          settleWith(
            event,
            event.event_type === "ExecutionFailed"
              ? "Agent execution failed"
              : "Agent execution reached terminal event",
            event.event_type === "ExecutionFailed" ? "error" : "info",
          );
          return;
        }

        if (idleTimer) {
          clearTimeout(idleTimer);
          idleTimer = undefined;
        }
        scheduleFallbackProbe();
      });

      if (hooks.signal?.aborted) {
        onAbort();
        return;
      }
      hooks.signal?.addEventListener("abort", onAbort);

      call.on("end", () => {
        if (settled) {
          return;
        }
        if (!executionId) {
          settled = true;
          cleanup();
          logger.error(
            "ExecuteAgent stream ended before the run's execution id arrived",
          );
          reject(
            new Error(
              "ExecuteAgent stream ended before the run's execution id arrived",
            ),
          );
          return;
        }
        void probePersistedTerminalState("stream_end");
      });

      call.on("error", (error: Error) => {
        if (settled) {
          return;
        }

        if (executionId) {
          logger.warn(
            { error, execution_id: executionId },
            "Agent execution stream errored before terminal event; checking persisted status",
          );
          void probePersistedTerminalState("stream_error").finally(() => {
            if (settled) {
              return;
            }

            settled = true;
            cleanup();
            logger.error({ error }, "Agent execution failed");
            reject(error);
          });
          return;
        }

        settled = true;
        cleanup();
        logger.error({ error }, "Agent execution failed");
        reject(error);
      });
    });
  }

  /**
   * Ask judge agents for a verdict on an output. The worker's service account
   * acts in the run's tenant, named by `x-tenant-id`: the orchestrator looks
   * for each judge among the agents that tenant sees.
   */
  async validateWithJudges(
    request: ValidateRequest,
    tenantId?: string,
  ): Promise<ValidateResponse> {
    const token = await getServiceToken();
    const meta = new grpc.Metadata();
    if (token) meta.add("authorization", `Bearer ${token}`);
    if (tenantId) {
      meta.add("x-tenant-id", tenantId);
    }
    await this.waitForChannel("ValidateWithJudges");
    return new Promise((resolve, reject) => {
      this.client.ValidateWithJudges(
        request,
        meta,
        (error: Error | null, response: ValidateResponse) => {
          if (error) {
            logger.error({ error }, "Validation with judges failed");
            reject(error);
          } else {
            logger.info(
              {
                score: response.score,
                confidence: response.confidence,
                binary_valid: response.binary_valid,
              },
              "Validation completed",
            );
            resolve(response);
          }
        },
      );
    });
  }

  /**
   * Query Cortex for patterns matching an error
   */
  async queryCortexPatterns(
    request: QueryCortexRequest,
  ): Promise<QueryCortexResponse> {
    const token = await getServiceToken();
    const meta = new grpc.Metadata();
    if (token) meta.add("authorization", `Bearer ${token}`);
    meta.add("x-tenant-id", request.tenant_id);
    await this.waitForChannel("QueryCortexPatterns");
    return new Promise((resolve, reject) => {
      this.client.QueryCortexPatterns(
        request,
        meta,
        (error: Error | null, response: QueryCortexResponse) => {
          if (error) {
            logger.error({ error }, "Cortex pattern query failed");
            reject(error);
          } else {
            logger.info(
              { pattern_count: response.patterns.length },
              "Cortex patterns retrieved",
            );
            resolve(response);
          }
        },
      );
    });
  }

  /**
   * Store a new pattern in Cortex
   */
  async storeCortexPattern(
    request: StoreCortexPatternRequest,
  ): Promise<StoreCortexPatternResponse> {
    const token = await getServiceToken();
    const meta = new grpc.Metadata();
    if (token) meta.add("authorization", `Bearer ${token}`);
    meta.add("x-tenant-id", request.tenant_id);
    await this.waitForChannel("StoreCortexPattern");
    return new Promise((resolve, reject) => {
      this.client.StoreCortexPattern(
        request,
        meta,
        (error: Error | null, response: StoreCortexPatternResponse) => {
          if (error) {
            logger.error({ error }, "Cortex pattern storage failed");
            reject(error);
          } else {
            logger.info(
              { pattern_id: response.pattern_id },
              "Cortex pattern stored",
            );
            resolve(response);
          }
        },
      );
    });
  }

  /**
   * Store a trajectory pattern in Cortex (ADR-049 Pillar 2)
   */
  async storeTrajectoryPattern(
    request: StoreTrajectoryPatternRequest,
  ): Promise<StoreTrajectoryPatternResponse> {
    const token = await getServiceToken();
    const meta = new grpc.Metadata();
    if (token) meta.add("authorization", `Bearer ${token}`);
    await this.waitForChannel("StoreTrajectoryPattern");
    return new Promise((resolve, reject) => {
      this.client.StoreTrajectoryPattern(
        request,
        meta,
        (error: Error | null, response: StoreTrajectoryPatternResponse) => {
          if (error) {
            logger.error({ error }, "Trajectory pattern storage failed");
            reject(error);
          } else {
            logger.info(
              { new_weight: response.new_weight },
              "Trajectory pattern stored",
            );
            resolve(response);
          }
        },
      );
    });
  }

  /**
   * Execute a deterministic container step without an LLM loop (ADR-050).
   * The worker's service account acts in the run's tenant, named by
   * `x-tenant-id` and by the request's `tenant_id`. `call` names what the
   * step is sent for, the same when it is sent again. `endsAt`, in ms, is when
   * the step's own time ends: the core starts no container after it and stops
   * one that still runs. It is told what is left, since its clock may differ.
   */
  async executeContainerRun(
    request: ExecuteContainerRunRequest,
    call?: string,
    /** Aborting drops the call, and the core removes the step's container. */
    signal?: AbortSignal,
    endsAt?: number,
  ): Promise<ExecuteContainerRunResponse> {
    const token = await getServiceToken();
    const meta = new grpc.Metadata();
    if (token) meta.add("authorization", `Bearer ${token}`);
    if (request.tenant_id) {
      meta.add("x-tenant-id", request.tenant_id);
    }
    if (call) meta.add("x-aegis-step-call", call);
    // A manifest's `cpu` is `cpu_millicores` in the contract, and gRPC drops
    // a field the contract does not have. Core counts a step that names no
    // CPU as one whole CPU.
    const { cpu, ...limits } = request.resources ?? {};
    const sent = {
      ...request,
      resources: request.resources && { ...limits, cpu_millicores: cpu },
    };
    await this.waitForChannel("ExecuteContainerRun");
    if (endsAt !== undefined) {
      const left = Math.max(0, Math.floor(endsAt - Date.now()));
      meta.add("x-aegis-step-ends-in-ms", String(left));
    }
    return new Promise((resolve, reject) => {
      const drop = () => open?.cancel();
      const open: grpc.ClientUnaryCall | undefined =
        this.client.ExecuteContainerRun(
          sent,
          meta,
          (error: Error | null, response: ExecuteContainerRunResponse) => {
            signal?.removeEventListener("abort", drop);
            if (error) {
              logger.error(
                { error, state_name: request.state_name },
                "Container run execution failed",
              );
              reject(error);
            } else {
              logger.info(
                {
                  exit_code: response.exit_code,
                  attempts: response.attempts,
                  state_name: request.state_name,
                },
                "Container run completed",
              );
              resolve(response);
            }
          },
        );
      if (signal?.aborted) drop();
      else signal?.addEventListener("abort", drop, { once: true });
    });
  }

  /**
   * Start a container state's services and answer once their ports accept
   * connections (AEGIS ADR-169, Update of 2026-12-19, where a service is
   * declared).
   */
  async startStateServices(
    request: StartStateServicesRequest,
  ): Promise<{ services: Array<{ name: string; address: string }> }> {
    return this.stateServicesCall("StartStateServices", request);
  }

  /** Remove a container state's services when it ends. */
  async stopStateServices(
    request: StopStateServicesRequest,
  ): Promise<{ removed: number }> {
    return this.stateServicesCall("StopStateServices", request);
  }

  private async stateServicesCall<T>(
    method: "StartStateServices" | "StopStateServices",
    request: { state_name: string; tenant_id?: string },
  ): Promise<T> {
    const token = await getServiceToken();
    const meta = new grpc.Metadata();
    if (token) meta.add("authorization", `Bearer ${token}`);
    if (request.tenant_id) meta.add("x-tenant-id", request.tenant_id);
    await this.waitForChannel(method);
    return new Promise((resolve, reject) => {
      this.client[method](request, meta, (error: Error | null, response: T) => {
        if (error) {
          logger.error(
            { error, state_name: request.state_name },
            `${method} failed`,
          );
          reject(error);
        } else {
          resolve(response);
        }
      });
    });
  }

  /**
   * Create an ephemeral workspace volume on the runtime (ADR-087)
   */
  async createWorkspaceVolume(request: {
    workflow_execution_id: string;
    tenant_id: string;
    ttl_hours: number;
    size_limit_mb: number;
  }): Promise<{ volume_id: string; remote_path: string }> {
    const token = await getServiceToken();
    const meta = new grpc.Metadata();
    if (token) meta.add("authorization", `Bearer ${token}`);
    await this.waitForChannel("CreateWorkspaceVolume");
    return new Promise((resolve, reject) => {
      this.client.CreateWorkspaceVolume(
        request,
        meta,
        (error: Error | null, response: any) => {
          if (error) {
            logger.error(
              { error, workflow_execution_id: request.workflow_execution_id },
              "Workspace volume creation failed",
            );
            reject(error);
          } else {
            logger.info(
              { volume_id: response.volume_id },
              "Workspace volume created",
            );
            resolve({
              volume_id: response.volume_id,
              remote_path: response.remote_path,
            });
          }
        },
      );
    });
  }

  /**
   * Destroy a workspace volume on the runtime (ADR-087)
   */
  async destroyWorkspaceVolume(request: {
    volume_id: string;
    workflow_execution_id: string;
  }): Promise<void> {
    const token = await getServiceToken();
    const meta = new grpc.Metadata();
    if (token) meta.add("authorization", `Bearer ${token}`);
    await this.waitForChannel("DestroyWorkspaceVolume");
    return new Promise((resolve, reject) => {
      this.client.DestroyWorkspaceVolume(
        request,
        meta,
        (error: Error | null, response: any) => {
          if (error) {
            logger.error(
              { error, volume_id: request.volume_id },
              "Workspace volume destruction failed",
            );
            reject(error);
          } else {
            logger.info(
              { volume_id: request.volume_id },
              "Workspace volume destroyed",
            );
            resolve();
          }
        },
      );
    });
  }

  /**
   * Invoke an output handler on the orchestrator (ADR-103)
   */
  async invokeOutputHandler(
    request: InvokeOutputHandlerRequest,
  ): Promise<InvokeOutputHandlerResponse> {
    const token = await getServiceToken();
    const meta = new grpc.Metadata();
    if (token) meta.add("authorization", `Bearer ${token}`);
    if (request.tenant_id) {
      meta.add("x-tenant-id", request.tenant_id);
    }
    await this.waitForChannel("InvokeOutputHandler");
    return new Promise((resolve, reject) => {
      this.client.InvokeOutputHandler(
        request,
        meta,
        (error: Error | null, response: InvokeOutputHandlerResponse) => {
          if (error) {
            logger.error(
              { error, execution_id: request.execution_id },
              "Output handler invocation failed",
            );
            reject(error);
          } else {
            logger.info(
              {
                execution_id: request.execution_id,
                success: response.success,
              },
              "Output handler invoked",
            );
            resolve(response);
          }
        },
      );
    });
  }

  /**
   * Run one of the workflow interpreter's repository steps (`diff`, `commit`
   * or `land`) on the repository the workflow run holds. The worker's service
   * account acts in the run's tenant, named by `x-tenant-id`.
   */
  async runRepositoryAction(
    request: RunRepositoryActionRequest,
    tenantId?: string,
  ): Promise<RunRepositoryActionResponse> {
    const token = await getServiceToken();
    const meta = new grpc.Metadata();
    if (token) meta.add("authorization", `Bearer ${token}`);
    if (tenantId) {
      meta.add("x-tenant-id", tenantId);
    }
    await this.waitForChannel("RunRepositoryAction");
    return new Promise((resolve, reject) => {
      this.client.RunRepositoryAction(
        request,
        meta,
        (error: Error | null, response: RunRepositoryActionResponse) => {
          if (error) {
            logger.error(
              {
                error,
                workflow_execution_id: request.workflow_execution_id,
                action: request.action,
              },
              "Repository action failed",
            );
            reject(error);
          } else {
            logger.info(
              {
                workflow_execution_id: request.workflow_execution_id,
                action: request.action,
                commit_sha: response.commit_sha,
                refused: Boolean(response.sentence),
              },
              "Repository action answered",
            );
            resolve(response);
          }
        },
      );
    });
  }

  /**
   * Run the workflow interpreter's image generation step: the orchestrator
   * generates the images with the node's image generation model and writes
   * them into the workflow execution's volume. The worker's service account
   * acts in the run's tenant, named by `x-tenant-id`.
   */
  /** A workflow's host action (AEGIS ADR-157 D4), RunHostAction. */
  async runHostAction(
    request: RunHostActionRequest,
    tenantId?: string,
  ): Promise<RunHostActionResponse> {
    const token = await getServiceToken();
    const meta = new grpc.Metadata();
    if (token) meta.add("authorization", `Bearer ${token}`);
    if (tenantId) {
      meta.add("x-tenant-id", tenantId);
    }
    await this.waitForChannel("RunHostAction");
    return new Promise((resolve, reject) => {
      this.client.RunHostAction(
        request,
        meta,
        (error: Error | null, response: RunHostActionResponse) => {
          if (error) {
            logger.error(
              {
                error,
                workflow_execution_id: request.workflow_execution_id,
                action: request.action,
              },
              "Host action failed",
            );
            reject(error);
          } else {
            logger.info(
              {
                workflow_execution_id: request.workflow_execution_id,
                action: request.action,
                ok: response.ok,
                refused: Boolean(response.sentence),
              },
              "Host action answered",
            );
            resolve(response);
          }
        },
      );
    });
  }

  async runImageGenerate(
    request: RunImageGenerateRequest,
    tenantId?: string,
  ): Promise<RunImageGenerateResponse> {
    const token = await getServiceToken();
    const meta = new grpc.Metadata();
    if (token) meta.add("authorization", `Bearer ${token}`);
    if (tenantId) {
      meta.add("x-tenant-id", tenantId);
    }
    await this.waitForChannel("RunImageGenerate");
    return new Promise((resolve, reject) => {
      this.client.RunImageGenerate(
        request,
        meta,
        (error: Error | null, response: RunImageGenerateResponse) => {
          if (error) {
            logger.error(
              {
                error,
                workflow_execution_id: request.workflow_execution_id,
              },
              "Image generation failed",
            );
            reject(error);
          } else {
            logger.info(
              {
                workflow_execution_id: request.workflow_execution_id,
                files: response.files?.length ?? 0,
                refused: Boolean(response.sentence),
              },
              "Image generation answered",
            );
            resolve(response);
          }
        },
      );
    });
  }

  /**
   * Close the gRPC connection
   */
  close(): void {
    this.client.close();
    logger.info("gRPC client closed");
  }

  /**
   * Run a workflow's ImageBuild state (AEGIS ADR-174), RunImageBuild: the
   * orchestrator builds on its node's rootless engine and answers the
   * outcome. Only a transport error rejects; a refusal or a failed build is
   * an outcome. Aborting `signal` cancels the call, and the orchestrator ends
   * the build.
   */
  async runImageBuild(
    request: RunImageBuildRequest,
    tenantId?: string,
    signal?: AbortSignal,
  ): Promise<RunImageBuildResponse> {
    const token = await getServiceToken();
    const meta = new grpc.Metadata();
    if (token) meta.add("authorization", `Bearer ${token}`);
    if (tenantId) {
      meta.add("x-tenant-id", tenantId);
    }
    await this.waitForChannel("RunImageBuild");
    signal?.throwIfAborted();
    return new Promise((resolve, reject) => {
      const onAbort = () => call.cancel();
      signal?.addEventListener("abort", onAbort);
      const call: { cancel(): void } = this.client.RunImageBuild(
        request,
        meta,
        (error: Error | null, response: RunImageBuildResponse) => {
          signal?.removeEventListener("abort", onAbort);
          if (error) {
            logger.error(
              {
                error,
                workflow_execution_id: request.workflow_execution_id,
                state_name: request.state_name,
              },
              "Image build failed",
            );
            reject(error);
          } else {
            logger.info(
              {
                workflow_execution_id: request.workflow_execution_id,
                state_name: request.state_name,
                outcome: response.outcome,
                node_id: response.node_id,
              },
              "Image build answered",
            );
            resolve(response);
          }
        },
      );
    });
  }
}

// Singleton instance
export const aegisRuntimeClient = new AegisRuntimeClient(
  config.grpc.runtimeUrl,
  config.grpc,
);

// Export for testing
export { AegisRuntimeClient };
