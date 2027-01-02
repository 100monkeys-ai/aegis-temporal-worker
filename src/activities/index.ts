/**
 * Temporal Activities
 * Activities call back to Rust services via gRPC
 */

import {
  ApplicationFailure,
  CancelledFailure,
  Context,
} from "@temporalio/activity";
import { logger } from "../logger.js";
import { aegisRuntimeClient, cancelAgentExecution } from "../grpc/client.js";
import { getServiceToken } from "../auth/token-manager.js";
import { bearerHeaders } from "../auth/bearer.js";
import type {
  ExecuteAgentRequest,
  ValidateRequest,
  StoreTrajectoryPatternRequest,
  TrajectoryStep,
  Blackboard,
  ExecuteContainerRunRequest,
  ExecuteContainerRunResponse,
  ContainerRunConfig,
  RepositoryAction,
  RunRepositoryActionRequest,
  RunRepositoryActionResponse,
  RunImageGenerateRequest,
  RunHostActionResponse,
  RunImageGenerateResponse,
  ImageBuildAnswer,
  ImageBuildConfig,
  RunImageBuildRequest,
  StartStateServicesRequest,
  StopStateServicesRequest,
} from "../types.js";
import { fetchWorkflowDefinition } from "./workflow-activities.js";
import { advertisedNodeTaskQueue } from "../placement.js";
import { fitted } from "../step-outputs.js";
import { endsAtStop } from "../stop.js";
import {
  isOver,
  resourcesUntil,
  STEP_OUT_OF_TIME,
} from "../step-time.js";

const UUID_PATTERN =
  /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

/**
 * Resolve an agent name to its UUID via the orchestrator REST API.
 * If the value is already a UUID it is returned as-is (fast path).
 * Phase 1c safety net: deploy-time resolution in register_workflow.rs (Phase 1a)
 * and gRPC-side lookup in server.rs (Phase 1b) handle most cases; this provides
 * a final defence for any path that bypasses those layers.
 */
async function resolveAgentId(
  nameOrId: string,
  tenantId?: string,
): Promise<string> {
  if (UUID_PATTERN.test(nameOrId)) {
    return nameOrId;
  }
  logger.warn(
    { agent_name: nameOrId },
    "agent_id is not a UUID — resolving via REST",
  );
  const orchestratorUrl =
    process.env.AEGIS_ORCHESTRATOR_URL || "http://localhost:8088";
  const url = `${orchestratorUrl}/v1/agents/lookup/${encodeURIComponent(nameOrId)}`;

  const MAX_RETRIES = 5;
  const BASE_DELAY_MS = 500;

  for (let attempt = 0; attempt <= MAX_RETRIES; attempt++) {
    const token = await getServiceToken();
    const headers: Record<string, string> = bearerHeaders(token);
    if (tenantId) headers["X-Tenant-Id"] = tenantId;
    const resp = await fetch(url, { headers });

    if (resp.ok) {
      const data = (await resp.json()) as { id: string };
      logger.info(
        { agent_name: nameOrId, resolved_id: data.id, attempt },
        "Resolved agent name to UUID",
      );
      return data.id;
    }

    if (resp.status === 404 && attempt < MAX_RETRIES) {
      const delay = BASE_DELAY_MS * Math.pow(2, attempt);
      logger.warn(
        { agent_name: nameOrId, attempt, delay_ms: delay },
        "Agent not yet visible in registry — retrying",
      );
      await new Promise((resolve) => setTimeout(resolve, delay));
      continue;
    }

    if (resp.status === 403) {
      throw new Error(
        `Agent '${nameOrId}' lookup returned HTTP 403 (Forbidden). ` +
          `The Temporal worker service account may lack the 'agent:read' scope. ` +
          `Check Keycloak client configuration.`,
      );
    }
    throw new Error(
      `Agent '${nameOrId}' not found (HTTP ${resp.status}). ` +
        `Deploy it with 'aegis agent deploy' before running this workflow.`,
    );
  }

  // Unreachable — loop always returns or throws — but satisfies TypeScript.
  throw new Error(
    `Agent '${nameOrId}' not found after ${MAX_RETRIES} retries.`,
  );
}

function normalizeAgentOutput(finalOutput: string | undefined): unknown {
  const rawOutput = finalOutput ?? "";
  const trimmedOutput = rawOutput.trim();

  // Strip markdown code fences (```json ... ``` or ``` ... ```)
  const stripped = trimmedOutput
    .replace(
      /^```(?:json|javascript|typescript|python|yaml|toml|bash|sh|text)?\s*\n?/i,
      "",
    )
    .replace(/\n?```\s*$/, "")
    .trim();

  if (
    (stripped.startsWith("{") && stripped.endsWith("}")) ||
    (stripped.startsWith("[") && stripped.endsWith("]"))
  ) {
    try {
      return JSON.parse(stripped);
    } catch {
      // Not valid JSON despite the shape — fall through to return stripped plain text.
    }
  }

  // Return stripped text (fence removed) so Handlebars gets clean content even for non-JSON output.
  return stripped || rawOutput;
}

/**
 * The score an agent's normalized final output carries: its `score` when the
 * output is a JSON object whose `score` is a number from 0.0 to 1.0.
 * Undefined otherwise; a missing score is never read as 0.
 */
function agentOutputScore(output: unknown): number | undefined {
  if (!output || typeof output !== "object" || Array.isArray(output)) {
    return undefined;
  }
  return unitInterval((output as Record<string, unknown>).score);
}

/**
 * The orchestrator's bound on an agent run when its manifest names none
 * (`DEFAULT_EXECUTION_TIMEOUT_SECONDS`, `orchestrator/core/src/domain/supervisor.rs`).
 */
export const DEFAULT_AGENT_RUN_LIMIT_SECONDS = 1800;

/**
 * An agent manifest's `spec.security.resources.timeout` in seconds, read as
 * the orchestrator reads it (`ResourceLimits::parse_timeout_seconds`): a whole
 * number of hours ("1h"), minutes ("20m") or seconds ("1200s", "1200").
 */
function parseRunTimeoutSeconds(raw: unknown): number | undefined {
  if (typeof raw !== "string") return undefined;
  const m = raw.trim().match(/^(\d+)\s*([hms]?)$/);
  if (!m) return undefined;
  const value = Number.parseInt(m[1], 10);
  if (m[2] === "h") return value * 3600;
  if (m[2] === "m") return value * 60;
  return value;
}

/**
 * The run limit of an agent, in seconds: its manifest's
 * `spec.security.resources.timeout`, else the orchestrator's 1,800 s. The
 * workflow sets the agent activity's own limit from it.
 */
export async function agentRunLimitSecondsActivity(params: {
  agentId: string;
  tenantId?: string;
}): Promise<number> {
  const agentId = await resolveAgentId(params.agentId, params.tenantId);
  const orchestratorUrl =
    process.env.AEGIS_ORCHESTRATOR_URL || "http://localhost:8088";
  const token = await getServiceToken();
  const headers: Record<string, string> = bearerHeaders(token);
  if (params.tenantId) headers["X-Tenant-Id"] = params.tenantId;
  const resp = await fetch(
    `${orchestratorUrl}/v1/agents/${encodeURIComponent(agentId)}`,
    { headers },
  );
  if (!resp.ok) {
    throw new Error(
      `Failed to read agent ${params.agentId} for its run limit (HTTP ${resp.status})`,
    );
  }
  const agent = (await resp.json()) as {
    manifest?: { spec?: { security?: { resources?: { timeout?: unknown } } } };
  };
  return (
    parseRunTimeoutSeconds(
      agent.manifest?.spec?.security?.resources?.timeout,
    ) ?? DEFAULT_AGENT_RUN_LIMIT_SECONDS
  );
}

/** How often the agent activity heartbeats while its run's stream lives. */
export const AGENT_RUN_HEARTBEAT_INTERVAL_MS = 30_000;

/**
 * What an agent activity's heartbeat records about its run. `run_begun` is
 * written only together with `execution_id`: a later attempt that finds the
 * run's id re-attaches to that run, and a run with no id is nothing it could
 * re-attach to. Until the run's id is known the activity sends no heartbeat at
 * all, so that its first heartbeat, which the SDK sends at once while it
 * throttles the ones after it, carries the id.
 */
interface AgentRunHeartbeat {
  run_begun: boolean;
  execution_id?: string;
}

function earlierAttemptRun(details: unknown): AgentRunHeartbeat | undefined {
  if (!details || typeof details !== "object") return undefined;
  const run = details as Partial<AgentRunHeartbeat>;
  if (run.run_begun !== true) return undefined;
  return {
    run_begun: true,
    execution_id:
      typeof run.execution_id === "string" && run.execution_id.length > 0
        ? run.execution_id
        : undefined,
  };
}

/** The status a run's record answers once the run has ended. */
const RUN_TERMINAL_STATUSES = new Set(["completed", "failed", "cancelled"]);

/**
 * The reasons the orchestrator ends a run whose cluster node died, restarted
 * or drained under it (AEGIS ADR-152 D5.6, D5.7, D5.9): the run was not
 * resumed, its container and its in-flight model call ended with its node.
 */
const RUN_LOST_REASON = /^(owner_lost|owner_restarted|node_drained):/;

/**
 * A run its node lost is retried as a new run (ADR-152 D5.8): the activity
 * clears its heartbeat details, so the next attempt starts a run instead of
 * re-attaching to the lost one, and fails with a retryable `AgentRunLost`.
 * The lost run's outbound side effects are bounded by the durable approval
 * gate (ADR-126): an approved call runs once, keyed by its approval id.
 */
function failIfRunLost(
  error: string | null | undefined,
  executionId: string | undefined,
  activity: Context | undefined,
): void {
  const lost = error ? RUN_LOST_REASON.exec(error) : null;
  if (!lost) return;
  activity?.heartbeat({ run_begun: false });
  throw ApplicationFailure.retryable(
    `The agent run${executionId ? ` ${executionId}` : ""} ended ${lost[1]}: its node was lost and it was not resumed; the next attempt starts a new run. (${error})`,
    "AgentRunLost",
  );
}

/** The first wait between two status reads of a re-attached run. */
const RUN_STATUS_FIRST_POLL_MS = 1_000;

/** The longest wait between two status reads of a re-attached run. */
const RUN_STATUS_MAX_POLL_MS = 30_000;

/**
 * What a run's record answers (`GET /v1/executions/{id}`): its status, lower
 * case, and once the run has ended its output (the last iteration's that has
 * one) and its error. A record of a run not yet ended, or from an orchestrator
 * that answers neither key, carries no output and no error.
 */
interface PersistedRun {
  status: string | null;
  finalOutput?: string;
  error?: string;
}

/**
 * The persisted record of an agent run (`GET /v1/executions/{id}`): the
 * orchestrator's record, the same read the client's status polling makes
 * (`fetchPersistedExecutionStatus` in `grpc/client.ts`). The worker's service
 * account names the run's tenant in `X-Tenant-Id`. An `error` beside a status
 * is the run's own error; an `error` with no status is a refusal of the read.
 */
async function persistedRunStatus(
  executionId: string,
  tenantId: string | undefined,
): Promise<PersistedRun> {
  const orchestratorUrl =
    process.env.AEGIS_ORCHESTRATOR_URL || "http://localhost:8088";
  const token = await getServiceToken();
  const headers: Record<string, string> = bearerHeaders(token);
  if (tenantId) headers["X-Tenant-Id"] = tenantId;
  const resp = await fetch(
    `${orchestratorUrl}/v1/executions/${encodeURIComponent(executionId)}`,
    { headers },
  );
  if (!resp.ok) {
    throw new Error(
      `Failed to fetch execution ${executionId} status (HTTP ${resp.status})`,
    );
  }
  const payload = (await resp.json()) as {
    status?: string;
    final_output?: string | null;
    error?: string | null;
  };
  const status =
    typeof payload.status === "string" ? payload.status.toLowerCase() : null;
  if (status === null && payload.error) throw new Error(payload.error);
  return {
    status,
    ...(typeof payload.final_output === "string"
      ? { finalOutput: payload.final_output }
      : {}),
    ...(typeof payload.error === "string" && payload.error.length > 0
      ? { error: payload.error }
      : {}),
  };
}

/** Resolve after `ms`, or at once when `signal` aborts. */
function waitOrAbort(ms: number, signal: AbortSignal): Promise<void> {
  return new Promise((resolve) => {
    if (signal.aborted) return resolve();
    const done = () => {
      clearTimeout(timer);
      signal.removeEventListener("abort", done);
      resolve();
    };
    const timer = setTimeout(done, ms);
    signal.addEventListener("abort", done);
  });
}

/**
 * Re-attach to the run an earlier attempt of this step began: start none,
 * keep heartbeating the same details, and read the run's persisted status
 * until it ends or the step's deadline (this attempt's start-to-close) passes.
 * The answer is the one the earlier attempt would have given from the run's
 * terminal event: `completed` with the record's output, or `failed` with the
 * record's error, or with its state where the record carries no error (a run
 * that ended with none, or an orchestrator that answers neither). Past the
 * deadline, or cancelled, it ends as the earlier attempt would have: it asks
 * the orchestrator to cancel the run.
 */
async function reattachToRun(
  executionId: string,
  tenantId: string | undefined,
  activity: Context,
): Promise<any> {
  const details: AgentRunHeartbeat = {
    run_begun: true,
    execution_id: executionId,
  };
  const beat = () => activity.heartbeat({ ...details });
  beat();
  const heartbeats = setInterval(beat, AGENT_RUN_HEARTBEAT_INTERVAL_MS);
  const signal = activity.cancellationSignal;
  const deadlineMs = Date.now() + activity.info.startToCloseTimeoutMs;
  logger.warn(
    { execution_id: executionId, attempt: activity.info.attempt },
    "Re-attaching to the agent run an earlier attempt of this step began",
  );

  try {
    for (let poll = 0; ; poll++) {
      if (signal.aborted) {
        await askToCancelRun(
          executionId,
          tenantId,
          "the activity ended before its run",
        );
        throw signal.reason;
      }

      let run: PersistedRun = { status: null };
      try {
        run = await persistedRunStatus(executionId, tenantId);
      } catch (error) {
        logger.warn(
          {
            execution_id: executionId,
            poll,
            error: error instanceof Error ? error.message : String(error),
          },
          "Failed to fetch the re-attached run's persisted status",
        );
      }

      const { status } = run;
      if (status === "completed") {
        // The output field and score as the stream's ExecutionCompleted
        // gives them from its final_output; empty where the record has none.
        const output = normalizeAgentOutput(run.finalOutput);
        const score = agentOutputScore(output);
        return {
          status: "completed",
          output,
          iterations: 0,
          execution_id: executionId,
          ...(score === undefined ? {} : { score }),
        };
      }
      if (status && RUN_TERMINAL_STATUSES.has(status)) {
        failIfRunLost(run.error, executionId, activity);
        return {
          status: "failed",
          error: run.error ?? `Execution reached persisted ${status} state`,
          iterations: 0,
          execution_id: executionId,
        };
      }

      const untilDeadlineMs = deadlineMs - Date.now();
      if (untilDeadlineMs <= 0) {
        await askToCancelRun(
          executionId,
          tenantId,
          "the step's deadline passed with the run not ended",
        );
        return {
          status: "failed",
          error: `Execution status polling exhausted at the step's deadline ${new Date(deadlineMs).toISOString()} with no terminal state after ${poll + 1} polls`,
          iterations: 0,
          execution_id: executionId,
        };
      }
      await waitOrAbort(
        Math.min(
          RUN_STATUS_FIRST_POLL_MS * 2 ** poll,
          RUN_STATUS_MAX_POLL_MS,
          untilDeadlineMs,
        ),
        signal,
      );
    }
  } finally {
    clearInterval(heartbeats);
  }
}

/** The current activity's context, or none when called outside an activity. */
function currentActivityContext(): Context | undefined {
  try {
    return endsAtStop(Context.current());
  } catch {
    return undefined;
  }
}

/**
 * The call a container step is sent for: this activity of this workflow run,
 * the same on each of its tries. A core that restarted while the step ran
 * takes the step's container over for the same call, and removes it for any
 * other (zaru ITEM-1946). None outside an activity.
 */
function containerStepCall(): string | undefined {
  const info = currentActivityContext()?.info;
  const runId = info?.workflowExecution?.runId;
  return info?.activityId && runId ? `${runId}/${info.activityId}` : undefined;
}

/**
 * Ask the orchestrator to cancel a run this step started. A refused cancel is
 * logged and never fails the step.
 */
async function askToCancelRun(
  executionId: string,
  tenantId: string | undefined,
  why: string,
): Promise<void> {
  try {
    await cancelAgentExecution(executionId, tenantId);
    logger.warn(
      { execution_id: executionId, why },
      "Asked the orchestrator to cancel the agent run",
    );
  } catch (error) {
    logger.error(
      {
        execution_id: executionId,
        why,
        error: error instanceof Error ? error.message : String(error),
      },
      "The orchestrator did not cancel the agent run",
    );
  }
}

/**
 * Execute an agent via Rust ExecutionService.
 *
 * An agent run starts once per step: it may send mail or change pages, so a
 * second start is a second act. Once the run's stream has begun, a failure of
 * this activity is not retried. An attempt that finds an earlier attempt's run
 * in its heartbeat details starts none: it re-attaches to that run and answers
 * its persisted result (the earlier attempt's worker may have been replaced
 * mid-run). When the activity ends before its run (cancelled, timed out), it
 * asks the orchestrator to cancel that run. A transport failure before the run
 * has begun is retried by the retry policy.
 */
export async function executeAgentActivity(params: {
  agentId: string;
  input: string;
  intent?: string;
  context: Blackboard;
  tenantId?: string;
  workflowExecutionId?: string;
  parentExecutionId?: string;
  securityContextName?: string;
  workspaceVolumeId?: string;
  workspaceVolumeMountPath?: string;
  temperature?: number;
  /** ADR-113: structured attachment refs carried on the dispatch. Forwarded
   * to the runtime as ExecuteAgentRequest.attachments so the agent can read
   * the files via the aegis.attachment.read tool. */
  attachments?: import("../types.js").AttachmentRef[];
}): Promise<any> {
  logger.info({ agent_id: params.agentId }, "Executing agent activity");

  const activity = currentActivityContext();
  const earlier = earlierAttemptRun(activity?.info.heartbeatDetails);
  if (earlier && activity) {
    if (earlier.execution_id) {
      return reattachToRun(earlier.execution_id, params.tenantId, activity);
    }
    // A guard: the heartbeat details carry run_begun only with the run's id,
    // so an earlier attempt's run with no id is not found here.
    throw ApplicationFailure.nonRetryable(
      "An earlier attempt of this step began the agent run; it is not started again.",
      "AgentRunAlreadyBegun",
    );
  }

  const resolvedAgentId = await resolveAgentId(params.agentId, params.tenantId);

  const request: ExecuteAgentRequest = {
    agent_id: resolvedAgentId,
    input: params.input,
    context_json: JSON.stringify(params.context),
    tenant_id: params.tenantId,
  };

  if (params.intent) {
    request.intent = params.intent;
  }

  if (params.workflowExecutionId) {
    request.workflow_execution_id = params.workflowExecutionId;
  }

  if (params.parentExecutionId) {
    request.parent_execution_id = params.parentExecutionId;
  }

  if (params.securityContextName) {
    request.security_context_name = params.securityContextName;
  }

  if (params.workspaceVolumeId) {
    request.workspace_volume_id = params.workspaceVolumeId;
    request.workspace_volume_mount_path =
      params.workspaceVolumeMountPath ?? "/workspace";
  }
  if (params.temperature !== undefined) {
    request.temperature = params.temperature;
  }
  if (params.attachments && params.attachments.length > 0) {
    request.attachments = params.attachments;
  }

  // Whether the run's stream has begun: a failure from then on is not retried.
  let runBegun = false;
  // The heartbeat details: run_begun only together with the run's id.
  const run: AgentRunHeartbeat = { run_begun: false };
  const beat = () => activity?.heartbeat({ ...run });
  let heartbeats: ReturnType<typeof setInterval> | undefined;

  try {
    // Call Rust ExecutionService via gRPC (streaming)
    const events = await aegisRuntimeClient.executeAgent(request, {
      onRunBegun: () => {
        runBegun = true;
      },
      onRunId: (executionId) => {
        runBegun = true;
        run.run_begun = true;
        run.execution_id = executionId;
        beat();
        if (activity && !heartbeats) {
          heartbeats = setInterval(beat, AGENT_RUN_HEARTBEAT_INTERVAL_MS);
        }
      },
      signal: activity?.cancellationSignal,
      // The status polling's deadline is this activity's own limit plus 60 s.
      stepTimeoutMs: activity?.info.startToCloseTimeoutMs,
    });

    // Extract final result from events
    const completedEvent = events.find(
      (e) => e.event_type === "ExecutionCompleted",
    );
    const failedEvent = events.find((e) => e.event_type === "ExecutionFailed");

    if (completedEvent) {
      const output = normalizeAgentOutput(completedEvent.final_output);
      const score = agentOutputScore(output);
      return {
        status: "completed",
        output,
        iterations: completedEvent.total_iterations || 0,
        execution_id: completedEvent.execution_id || undefined,
        // The state carries its agent's score so that score transitions can
        // read it (AEGIS ADR-017, Update of 2026-10-02). An output that is
        // not a JSON object with a numeric score from 0.0 to 1.0 carries none.
        ...(score === undefined ? {} : { score }),
      };
    }

    if (failedEvent) {
      failIfRunLost(
        failedEvent.reason,
        failedEvent.execution_id || run.execution_id,
        activity,
      );
      return {
        status: "failed",
        error: failedEvent.reason || "Unknown error",
        iterations: failedEvent.total_iterations || 0,
        execution_id: failedEvent.execution_id || undefined,
      };
    }

    throw new Error("No completion or failure event received");
  } catch (error) {
    if (error instanceof ApplicationFailure && error.type === "AgentRunLost") {
      // Ended by the orchestrator, not by this activity: nothing to cancel,
      // and retryable by design.
      throw error;
    }
    logger.error(
      { error, agent_id: params.agentId, execution_id: run.execution_id },
      "Agent execution activity failed",
    );
    // ABORTED before a run's id is the orchestrator putting the start off: it
    // made no run, so the activity's retries may ask again
    // (aegis-architecture ITEM-297). A lost connection has another code.
    const putOff =
      !run.execution_id && (error as { code?: number } | null)?.code === 10;
    if (!runBegun || putOff) {
      throw error;
    }
    if (run.execution_id) {
      await askToCancelRun(
        run.execution_id,
        params.tenantId,
        "the activity ended before its run",
      );
    }
    if (activity?.cancellationSignal.aborted) {
      // Cancelled or timed out: the activity ends as cancelled, and a retry
      // finds this run in its heartbeat details and starts none.
      throw activity.cancellationSignal.reason ?? error;
    }
    throw ApplicationFailure.nonRetryable(
      `The agent run${run.execution_id ? ` ${run.execution_id}` : ""} began and its stream failed: ${error instanceof Error ? error.message : String(error)}`,
      "AgentRunInterrupted",
    );
  } finally {
    if (heartbeats) clearInterval(heartbeats);
  }
}

/**
 * Run one of the workflow interpreter's repository steps (RunRepositoryAction):
 * `diff`, `commit` (with its message) or `land` on the repository the workflow
 * run holds, or `tree_diff`, `tree_write` (with its message) or `tree_land`
 * (with its message, the lane's intent) on the Carbon Forge tree a
 * carbon-forge run holds (AEGIS ADR-147), or `tree_cut` and `archive_render`
 * (with the cut's name as the message), `archive_push`, or
 * `archive_deploy_wait` (with its message passed through unchanged, a cut
 * name or the JSON object the orchestrator parses) (AEGIS ADR-149). A
 * refusal is answered, not thrown:
 * its `sentence` is the orchestrator's, and the workflow fails the state with
 * it.
 */
export async function runRepositoryActionActivity(params: {
  workflow_execution_id: string;
  action: RepositoryAction;
  message?: string;
  state_name?: string;
  tenant_id?: string;
}): Promise<RunRepositoryActionResponse> {
  logger.info(
    {
      workflow_execution_id: params.workflow_execution_id,
      action: params.action,
    },
    "Executing repository action activity",
  );

  const request: RunRepositoryActionRequest = {
    workflow_execution_id: params.workflow_execution_id,
    action: params.action,
  };
  // The request's one argument field: the commit message, tree_write's change
  // message, tree_land's intent, tree_cut's and archive_render's cut name,
  // and archive_deploy_wait's message unchanged, never parsed here (AEGIS
  // ADR-149), as are alert_raise's, alert_resolve's and alert_heartbeat's JSON arguments
  // (Carbon Forge ADR-0228 D5); archive_push, drift_report and the diffs
  // send none.
  if (
    (params.action === "commit" ||
      params.action === "tree_write" ||
      params.action === "tree_land" ||
      params.action === "tree_cut" ||
      params.action === "archive_render" ||
      params.action === "archive_deploy_wait" ||
      params.action === "alert_raise" ||
      params.action === "alert_resolve" ||
      params.action === "alert_heartbeat") &&
    params.message !== undefined
  ) {
    request.message = params.message;
  }
  // The state this step is, which the orchestrator's gate checks against the
  // run's manifest (AEGIS ADR-164, Update of 2026-12-16, item 3).
  if (params.state_name) {
    request.state_name = params.state_name;
  }

  const response = await aegisRuntimeClient.runRepositoryAction(
    request,
    params.tenant_id || undefined,
  );

  // An optional field the orchestrator did not set is absent, never "".
  return {
    commit_sha: response.commit_sha || undefined,
    branch: response.branch ?? "",
    ref: response.ref ?? "",
    diff: response.diff || undefined,
    sentence: response.sentence || undefined,
  };
}

/** How often a host action's activity heartbeats while the orchestrator runs it. */
export const HOST_ACTION_HEARTBEAT_INTERVAL_MS = 10_000;

/** How often a gated host action's approval wait reads its outcome. */
export const HOST_ACTION_APPROVAL_POLL_MS = 15_000;

/**
 * Run a workflow's host action (AEGIS ADR-157 D4) through RunHostAction:
 * host_state_plan, host_state_apply, edge_fleet_invoke, edge_daemon_release,
 * http_check, tool_call, a provider state, agent_create or workflow_create,
 * its rendered
 * arguments sent as one JSON object. A refusal is answered, not thrown, and the workflow fails
 * the state with the orchestrator's sentence. The activity heartbeats while
 * the call is open, so a worker replaced mid-step (its host rolled, ADR-157
 * D6) fails the step within its heartbeat timeout rather than at its limit.
 */
export async function runHostActionActivity(params: {
  workflow_execution_id: string;
  action: string;
  args: Record<string, string>;
  state_name?: string;
  tenant_id?: string;
}): Promise<RunHostActionResponse> {
  logger.info(
    {
      workflow_execution_id: params.workflow_execution_id,
      action: params.action,
    },
    "Executing host action activity",
  );
  const activity = currentActivityContext();
  const heartbeats = activity
    ? setInterval(() => activity.heartbeat(), HOST_ACTION_HEARTBEAT_INTERVAL_MS)
    : undefined;
  try {
    const response = await aegisRuntimeClient.runHostAction(
      {
        workflow_execution_id: params.workflow_execution_id,
        action: params.action,
        args_json: JSON.stringify(params.args),
        ...(params.state_name ? { state_name: params.state_name } : {}),
      },
      params.tenant_id || undefined,
    );
    return {
      result_json: response.result_json || "null",
      ok: Boolean(response.ok),
      sentence: response.sentence || undefined,
    };
  } finally {
    if (heartbeats) clearInterval(heartbeats);
  }
}

/** Whether a host action's answer says its approval is not yet settled. */
function awaitingApproval(answer: RunHostActionResponse): boolean {
  try {
    const result = JSON.parse(answer.result_json) as Record<string, unknown>;
    return Boolean(
      result && (result.approval_pending || result.approval_running),
    );
  } catch {
    return false;
  }
}

/**
 * Wait for a gated host action's approval (ADR-126 D2, D4): read its
 * outcome by the orchestrator's `host_action_outcome` every
 * HOST_ACTION_APPROVAL_POLL_MS, heartbeating, until its person answered and
 * the call ran, or the request was denied or expired. The wait only reads,
 * so a retry on another worker waits again; it is the workflow's wait, apart
 * from the action's own limit.
 */
export async function awaitHostActionApprovalActivity(params: {
  workflow_execution_id: string;
  approval_id: string;
  tenant_id?: string;
}): Promise<RunHostActionResponse> {
  const activity = currentActivityContext();
  for (;;) {
    const answer = await runHostActionActivity({
      workflow_execution_id: params.workflow_execution_id,
      action: "host_action_outcome",
      args: { approval_id: params.approval_id },
      ...(params.tenant_id ? { tenant_id: params.tenant_id } : {}),
    });
    if (!awaitingApproval(answer)) return answer;
    activity?.heartbeat();
    await new Promise((resolve) =>
      setTimeout(resolve, HOST_ACTION_APPROVAL_POLL_MS),
    );
  }
}

/**
 * Run the workflow interpreter's image generation step (RunImageGenerate): the
 * orchestrator writes the images into the workflow run's volume and answers
 * each file. `count` arrives rendered as a string and is sent as an integer; a
 * count that is not an integer from 1 to 4 is answered as a refusal before any
 * call. A refusal is answered, not thrown: its `sentence` is the
 * orchestrator's, and the workflow fails the state with it.
 */
export async function runImageGenerateActivity(params: {
  workflow_execution_id: string;
  prompt: string;
  alias?: string;
  size?: string;
  count?: string;
  path?: string;
  tenant_id?: string;
}): Promise<RunImageGenerateResponse> {
  logger.info(
    { workflow_execution_id: params.workflow_execution_id },
    "Executing image generation activity",
  );

  const request: RunImageGenerateRequest = {
    workflow_execution_id: params.workflow_execution_id,
    prompt: params.prompt,
  };
  // An optional argument the state did not set is absent, never "".
  if (params.alias) request.alias = params.alias;
  if (params.size) request.size = params.size;
  if (params.count !== undefined && params.count !== "") {
    const count = /^[0-9]+$/.test(params.count) ? Number(params.count) : NaN;
    if (!Number.isInteger(count) || count < 1 || count > 4) {
      return { files: [], sentence: "'count' is 1 to 4" };
    }
    request.count = count;
  }
  if (params.path) request.path = params.path;

  const response = await aegisRuntimeClient.runImageGenerate(
    request,
    params.tenant_id || undefined,
  );

  // An optional field the orchestrator did not set is absent, never "".
  return {
    files: (response.files ?? []).map((file) => ({
      volume_id: file.volume_id,
      path: file.path,
      content_type: file.content_type,
      size_bytes: file.size_bytes,
    })),
    sentence: response.sentence || undefined,
  };
}

/**
 * Validate output with judge agents
 */
export async function validateOutputActivity(params: {
  output: string;
  task?: string;
  judges: Array<{ agent_id: string; weight?: number; input_template?: string }>;
  consensus_strategy?: string;
  consensus_threshold?: number;
  context_json?: string;
  securityContextName?: string;
  /** The run's tenant: the judges are looked for among the agents it sees. */
  tenantId?: string;
}): Promise<any> {
  logger.info(
    { judge_count: params.judges.length },
    "Validating output with judges",
  );

  const request: ValidateRequest = {
    output: params.output,
    task: params.task,
    judges: params.judges.map((j) => ({
      agent_id: j.agent_id,
      weight: j.weight,
      input_template: j.input_template,
    })),
    consensus: params.consensus_strategy
      ? {
          strategy: params.consensus_strategy,
          threshold: params.consensus_threshold ?? 0.8,
        }
      : undefined,
    context_json: params.context_json,
    security_context_name: params.securityContextName,
  };

  try {
    const response = await aegisRuntimeClient.validateWithJudges(
      request,
      params.tenantId,
    );

    return {
      score: response.score,
      confidence: response.confidence,
      binary_valid: response.binary_valid,
      individual_results: response.individual_results,
      reasoning: response.reasoning,
    };
  } catch (error) {
    logger.error({ error }, "Validation activity failed");
    throw error;
  }
}

/** The confidence of a verdict that states none: the orchestrator's
 * `ABSENT_CONFIDENCE` (aegis-orchestrator domain/validation.rs). */
const ABSENT_VERDICT_CONFIDENCE = 0.8;

/** The longest answer, in characters, a verdict is read from. */
const VERDICT_ANSWER_MAX_CHARS = 1_000_000;

interface AgentVerdict {
  agent: string;
  score: number;
  confidence: number;
  reasoning: string;
  weight: number;
}

function unitInterval(value: unknown): number | undefined {
  return typeof value === "number" && value >= 0 && value <= 1
    ? value
    : undefined;
}

/**
 * Read an agent's final output as a verdict, by the orchestrator's contract
 * (read_judge_verdict): the first fenced block when there is one, else the
 * whole output, as a JSON object whose `score` is a number from 0.0 to 1.0.
 * Undefined when the output is not a verdict, or is longer than one is read from.
 */
function readAgentVerdict(
  output: string,
): Omit<AgentVerdict, "agent" | "weight"> | undefined {
  if (output.length > VERDICT_ANSWER_MAX_CHARS) return undefined;
  const opening = output.indexOf("```");
  const closing = opening === -1 ? -1 : output.indexOf("```", opening + 3);
  const candidate = (
    closing === -1
      ? output
      : output.slice(opening + 3, closing).replace(/^[a-zA-Z]*/, "")
  ).trim();
  let value: unknown;
  try {
    value = JSON.parse(candidate);
  } catch {
    return undefined;
  }
  if (!value || typeof value !== "object" || Array.isArray(value)) {
    return undefined;
  }
  const fields = value as Record<string, unknown>;
  const score = unitInterval(fields.score);
  if (score === undefined) return undefined;
  const confidence =
    fields.confidence === undefined || fields.confidence === null
      ? ABSENT_VERDICT_CONFIDENCE
      : unitInterval(fields.confidence);
  if (confidence === undefined) return undefined;
  const reasoning = ["reasoning", "feedback", "message"]
    .map((k) => fields[k])
    .find((v): v is string => typeof v === "string");
  return { score, confidence, reasoning: reasoning ?? "" };
}

/**
 * Combine verdicts by the state's strategy, as the orchestrator's
 * validation_service.rs combines its judges' verdicts.
 */
function combineVerdicts(
  verdicts: AgentVerdict[],
  strategy: string,
  threshold: number,
): { score: number; confidence: number } {
  const count = verdicts.length;
  const mean = (xs: number[]) => xs.reduce((a, b) => a + b, 0) / xs.length;
  switch (strategy) {
    case "majority_vote": {
      const pass = verdicts.filter((v) => v.score >= threshold).length;
      const fail = count - pass;
      const score = pass > fail ? 1.0 : fail > pass ? 0.0 : 0.5;
      const margin = Math.min(Math.abs(pass - fail) / count, 1.0);
      return {
        score,
        confidence:
          margin * 0.7 + mean(verdicts.map((v) => v.confidence)) * 0.3,
      };
    }
    case "unanimous": {
      const allPass = verdicts.every((v) => v.score >= threshold);
      return {
        score: allPass ? mean(verdicts.map((v) => v.score)) : 0.0,
        confidence: Math.min(...verdicts.map((v) => v.confidence)),
      };
    }
    case "best_of_n": {
      const top = [...verdicts].sort(
        (a, b) => b.score * b.confidence - a.score * a.confidence,
      );
      const totalWeight = top.reduce((a, v) => a + v.weight, 0);
      return {
        score:
          totalWeight > 0
            ? top.reduce((a, v) => a + v.score * v.weight, 0) / totalWeight
            : mean(top.map((v) => v.score)),
        confidence: mean(top.map((v) => v.confidence)),
      };
    }
    default: {
      // weighted_average
      const totalWeight = verdicts.reduce((a, v) => a + v.weight, 0);
      const weightOf = (v: AgentVerdict) =>
        totalWeight > 0 ? v.weight / totalWeight : 1 / count;
      const unweightedMean = mean(verdicts.map((v) => v.score));
      const variance = mean(
        verdicts.map((v) => (v.score - unweightedMean) ** 2),
      );
      const agreement = 1.0 - Math.min(variance / 0.25, 1.0);
      return {
        score: verdicts.reduce((a, v) => a + v.score * weightOf(v), 0),
        confidence:
          agreement * 0.7 +
          verdicts.reduce((a, v) => a + v.confidence * weightOf(v), 0) * 0.3,
      };
    }
  }
}

/**
 * The consensus of a ParallelAgents state without judges_for_parallel: the
 * agents' own verdicts combined by the state's strategy. With no verdict to
 * combine it carries no score and says so; it never reports a score of its own.
 */
function consensusOfAgentVerdicts(
  results: Array<{ output: string; agent: string; weight: number }>,
  consensus: { strategy: string; threshold: number },
): Record<string, unknown> {
  const verdicts: AgentVerdict[] = [];
  const withoutVerdict: string[] = [];
  for (const r of results) {
    const verdict = readAgentVerdict(r.output);
    if (verdict) {
      verdicts.push({ ...verdict, agent: r.agent, weight: r.weight });
    } else {
      withoutVerdict.push(r.agent);
    }
  }
  const metadata = {
    individual_outputs: results.map((r) => r.output),
    individual_results: verdicts.map((v) => ({
      agent: v.agent,
      score: v.score,
      confidence: v.confidence,
      reasoning: v.reasoning,
    })),
    agents_without_verdict: withoutVerdict,
  };
  if (verdicts.length === 0) {
    return {
      strategy: consensus.strategy,
      metadata: {
        ...metadata,
        reasoning:
          "No judge agents are configured for this ParallelAgents state and none of its agents returned a verdict (a JSON object with a score from 0.0 to 1.0): there is no score to combine.",
      },
    };
  }
  const combined = combineVerdicts(
    verdicts,
    consensus.strategy,
    consensus.threshold,
  );
  const missing =
    withoutVerdict.length > 0
      ? ` ${withoutVerdict.length} returned no verdict (${withoutVerdict.join(", ")}) and are not counted.`
      : "";
  return {
    score: combined.score,
    confidence: combined.confidence,
    strategy: consensus.strategy,
    metadata: {
      ...metadata,
      reasoning: `No judge agents are configured for this ParallelAgents state: the consensus combines the verdicts of ${verdicts.length} of its ${results.length} agents by ${consensus.strategy}.${missing}`,
    },
  };
}

/** One text of a panel's agents, each part after its agent's name in square
 *  brackets: how its judges are given the outputs and the inputs. */
function byAgent(parts: Array<{ agent: string; text: string }>): string {
  return parts.map((p) => `[${p.agent}]:\n${p.text}`).join("\n\n---\n\n");
}

/**
 * Execute multiple agents in parallel. Each agent runs to its own run limit
 * (`timeoutSeconds`, read by the workflow), and the activity heartbeats while
 * the panel runs.
 */
export async function executeParallelAgentsActivity(params: {
  agents: Array<{
    agent: string;
    input: string;
    weight?: number;
    /** The agent's own run limit in seconds. */
    timeoutSeconds: number;
  }>;
  /** External judge agents from the state's `judges_for_parallel` field (ADR-016). */
  judges?: Array<{
    agent_id: string;
    weight?: number;
    input_template?: string;
  }>;
  consensus: {
    strategy: string;
    threshold: number;
  };
  securityContextName?: string;
  tenantId?: string;
  /** The workflow execution the panel belongs to: each agent run and judge
   *  acts as part of it (security audit 015 B and C). */
  workflowExecutionId: string;
}): Promise<any> {
  logger.info(
    { agent_count: params.agents.length },
    "Executing parallel agents",
  );

  const activity = currentActivityContext();
  const heartbeats = activity
    ? setInterval(() => activity.heartbeat(), AGENT_RUN_HEARTBEAT_INTERVAL_MS)
    : undefined;

  try {
    // Execute all agents in parallel
    const results = await Promise.all(
      params.agents.map(async (agentConfig) => {
        const resolvedAgent = await resolveAgentId(
          agentConfig.agent,
          params.tenantId,
        );
        const events = await aegisRuntimeClient.executeAgent({
          agent_id: resolvedAgent,
          input: agentConfig.input,
          context_json: JSON.stringify({ input: agentConfig.input }),
          timeout_seconds: agentConfig.timeoutSeconds,
          security_context_name: params.securityContextName,
          tenant_id: params.tenantId,
          workflow_execution_id: params.workflowExecutionId,
        });

        // Extract output
        const completedEvent = events.find(
          (e) => e.event_type === "ExecutionCompleted",
        );
        if (completedEvent) {
          return {
            output: completedEvent.final_output || "",
            agent: agentConfig.agent,
            weight: agentConfig.weight || 1.0,
          };
        }

        throw new Error(
          `Agent ${agentConfig.agent} did not complete successfully`,
        );
      }),
    );

    // All agents completed – validate the combined output with dedicated judge agents.
    // judges_for_parallel must be a *separate* set of agents from the workers above;
    // passing workers as their own judges would violate ADR-016 (agents cannot judge themselves).
    if (!params.judges || params.judges.length === 0) {
      // No external judges: the agents' own verdicts are the scores to combine.
      return {
        consensus: consensusOfAgentVerdicts(results, params.consensus),
      };
    }

    const outputsForValidation = byAgent(
      results.map((r) => ({ agent: r.agent, text: r.output })),
    );

    const validationResult = await aegisRuntimeClient.validateWithJudges(
      {
        output: outputsForValidation,
        // What each agent was asked: the judges' task and criteria.
        task: byAgent(
          params.agents.map((a) => ({ agent: a.agent, text: a.input })),
        ),
        judges: params.judges,
        consensus: {
          strategy: params.consensus.strategy,
          threshold: params.consensus.threshold,
        },
        context_json: JSON.stringify({
          execution_id: params.workflowExecutionId,
        }),
        security_context_name: params.securityContextName,
      },
      params.tenantId,
    );

    return {
      consensus: {
        score: validationResult.score,
        confidence: validationResult.confidence,
        binary_valid: validationResult.binary_valid,
        strategy: params.consensus.strategy,
        metadata: {
          individual_outputs: results.map((r) => r.output),
          individual_results: validationResult.individual_results,
          reasoning: validationResult.reasoning,
        },
      },
    };
  } catch (error) {
    logger.error({ error }, "Parallel agents activity failed");
    throw error;
  } finally {
    if (heartbeats) clearInterval(heartbeats);
  }
}

/**
 * Store a successful trajectory in Cortex memory (ADR-049 Pillar 2)
 */
export async function storeTrajectoryPatternActivity(params: {
  taskSignature: string;
  steps: TrajectoryStep[];
  successScore: number;
}): Promise<any> {
  logger.info(
    { task_signature: params.taskSignature, step_count: params.steps.length },
    "Storing trajectory pattern",
  );

  const request: StoreTrajectoryPatternRequest = {
    task_signature: params.taskSignature,
    steps: params.steps,
    success_score: params.successScore,
  };

  try {
    const response = await aegisRuntimeClient.storeTrajectoryPattern(request);
    return {
      trajectory_id: response.trajectory_id,
      new_weight: response.new_weight,
      deduplicated: response.deduplicated,
    };
  } catch (error) {
    // Cortex storage failure must never crash the workflow — log and swallow.
    logger.warn(
      { error, task_signature: params.taskSignature },
      "Trajectory pattern storage failed (non-fatal)",
    );
    return null;
  }
}

import { publishEventActivity } from "./event-activities.js";
import { executeOutputHandlerActivity } from "./output-handler.js";
import { fireScheduleActivity } from "./schedule-activities.js";

/**
 * Create an ephemeral workspace volume for a workflow execution (ADR-087)
 */
export async function createEphemeralWorkspaceActivity(params: {
  execution_id: string;
  ttl_hours: number;
  tenant_id: string;
  size_limit_mb: number;
}): Promise<{ volume_id: string; remote_path: string | undefined }> {
  logger.info(
    { execution_id: params.execution_id },
    "Creating ephemeral workspace volume",
  );
  const response = await aegisRuntimeClient.createWorkspaceVolume({
    workflow_execution_id: params.execution_id,
    tenant_id: params.tenant_id,
    ttl_hours: params.ttl_hours,
    size_limit_mb: params.size_limit_mb,
  });
  logger.info(
    { volume_id: response.volume_id, remote_path: response.remote_path },
    "Ephemeral workspace volume created",
  );
  return { volume_id: response.volume_id, remote_path: response.remote_path };
}

/**
 * Destroy a workspace volume after workflow completion (ADR-087)
 */
export async function destroyWorkspaceVolumeActivity(params: {
  volume_id: string;
  execution_id: string;
  tenant_id: string;
}): Promise<void> {
  logger.info({ volume_id: params.volume_id }, "Destroying workspace volume");
  await aegisRuntimeClient.destroyWorkspaceVolume({
    volume_id: params.volume_id,
    workflow_execution_id: params.execution_id,
  });
  logger.info({ volume_id: params.volume_id }, "Workspace volume destroyed");
}

/**
 * What an activity throws for a failed gRPC call: FAILED_PRECONDITION and
 * INVALID_ARGUMENT are the orchestrator's answers, not transport errors, so
 * they fail the activity once, as `type`, with the orchestrator's sentence.
 * Any other error is thrown as it came, for the activity's retries.
 */
function refusalOf(error: unknown, type: string): unknown {
  const { details } = error as { details?: string };
  return isRefusal(error)
    ? ApplicationFailure.nonRetryable(details ?? String(error), type)
    : error;
}

function isRefusal(error: unknown): boolean {
  const { code } = error as { code?: number };
  return code === 9 || code === 3;
}

/**
 * What a container step's activity throws for a failed call, once the step's
 * own time, if its end is given, is over: a failure Temporal does not try
 * again, since the activity's limit then only leaves room for the step's cache
 * and artifacts. A refusal and a cancellation stay what they are.
 */
function stepFailure(error: unknown, ownTimeEndsAt: number | undefined) {
  const failure = refusalOf(error, "ContainerStepRefused");
  if (
    failure !== error ||
    error instanceof CancelledFailure ||
    !isOver(ownTimeEndsAt)
  ) {
    return failure;
  }
  const { details } = error as { details?: string };
  return ApplicationFailure.nonRetryable(
    details ?? (error instanceof Error ? error.message : String(error)),
    STEP_OUT_OF_TIME,
  );
}

/** Refuses to start a step whose own time is over. */
function startsWithin(ownTimeEndsAt: number | undefined): void {
  if (!isOver(ownTimeEndsAt)) return;
  throw ApplicationFailure.nonRetryable(
    "the state's time was over before the step could be started",
    STEP_OUT_OF_TIME,
  );
}

/**
 * Runs a container step whose own time ends at `endsAt`. The tries are made
 * here and not by the orchestrator: it is asked for one at a time, with what
 * is left as its limit, and for none after the end. It is told the end too,
 * for what it does before the container starts is part of that time. They
 * are otherwise as the orchestrator makes them: a step that ended, with
 * whatever exit code, or was refused is not tried again, and the wait before
 * the next try grows by a second each time, to 30 at most.
 *
 * An answer is taken whenever it comes. The step ended in time, and its cache
 * and artifacts were read out after.
 */
async function executeWithin(
  endsAt: number,
  params: ExecuteContainerRunRequest,
  signal: AbortSignal | undefined,
): Promise<ExecuteContainerRunResponse> {
  const tries = params.max_attempts ?? 1;
  const isEnded = () => signal?.aborted || isOver(endsAt);
  for (let attempt = 1; ; attempt++) {
    try {
      const response = await aegisRuntimeClient.executeContainerRun(
        {
          ...params,
          resources: resourcesUntil(params.resources, endsAt),
          max_attempts: 1,
        },
        containerStepCall(),
        signal,
        endsAt,
      );
      return attempt === 1 ? response : { ...response, attempts: attempt };
    } catch (error) {
      if (attempt >= tries || isRefusal(error) || isEnded()) throw error;
      logger.warn(
        { error, state_name: params.state_name, attempt },
        "Container step failed; it is tried again",
      );
      await waitOrAbort(
        Math.min(attempt, 30) * 1000,
        signal ?? new AbortController().signal,
      );
      if (isEnded()) throw error;
    }
  }
}

/** How often a container step's activity heartbeats while its call is open. */
export const CONTAINER_STEP_HEARTBEAT_INTERVAL_MS = 10_000;

/**
 * Runs a container step's call to the core with a heartbeat beside it.
 * Temporal tells a running activity of a cancellation only in the answer to a
 * heartbeat: the signal then drops the call, the core removes the step's
 * container and gives its room back, and the activity ends as cancelled
 * instead of holding its run until the container ends by itself
 * (aegis-architecture ITEM-565). No heartbeat timeout goes with it, so a
 * worker that is gone is noticed as before, at the step's limit.
 */
async function whileBeating<T>(
  run: (signal: AbortSignal | undefined) => Promise<T>,
): Promise<T> {
  const activity = currentActivityContext();
  const signal = activity?.cancellationSignal;
  const heartbeats = activity
    ? setInterval(
        () => activity.heartbeat(),
        CONTAINER_STEP_HEARTBEAT_INTERVAL_MS,
      )
    : undefined;
  try {
    const answer = await run(signal);
    if (signal?.aborted) throw signal.reason;
    return answer;
  } catch (error) {
    throw signal?.aborted ? (signal.reason ?? error) : error;
  } finally {
    if (heartbeats) clearInterval(heartbeats);
  }
}

/**
 * Execute a single deterministic container step without an LLM loop (ADR-050)
 *
 * Maps to the gRPC ExecuteContainerRun RPC on the Rust AegisRuntime service.
 * Retry logic is handled inside the Rust use case (RunContainerStepUseCase);
 * max_attempts controls how many times the orchestrator retries before surfacing failure.
 * With `own_time_ends_at` the tries are made here (`executeWithin`).
 * A step refused before any container fails with the orchestrator's sentence
 * and is not asked again. Its answer weighs at most `most_answered`, for it
 * goes into the run's history. `own_time_ends_at`, in ms, is given when the
 * activity may last longer than the step's own time: no try starts after it.
 */
export async function executeContainerRunActivity({
  most_answered,
  own_time_ends_at,
  ...params
}: ExecuteContainerRunRequest & {
  most_answered?: number;
  own_time_ends_at?: number;
}): Promise<ExecuteContainerRunResponse> {
  logger.info(
    { state_name: params.state_name, image: params.image },
    "Executing container run activity",
  );
  startsWithin(own_time_ends_at);

  try {
    const response = await whileBeating((signal) =>
      own_time_ends_at === undefined
        ? aegisRuntimeClient.executeContainerRun(
            params,
            containerStepCall(),
            signal,
          )
        : executeWithin(own_time_ends_at, params, signal),
    );
    logger.info(
      {
        state_name: params.state_name,
        exit_code: response.exit_code,
        attempts: response.attempts,
      },
      "Container run activity completed",
    );
    return fitted(response, most_answered);
  } catch (error) {
    logger.error(
      { error, state_name: params.state_name },
      "Container run activity failed",
    );
    throw stepFailure(error, own_time_ends_at);
  }
}

/**
 * `Promise.allSettled` over `run` of each item, begun in their order and at
 * most `most` at once; all at once when it is not given.
 */
async function allSettledInTurn<T, R>(
  items: readonly T[],
  most: number | undefined,
  run: (item: T) => Promise<R>,
): Promise<PromiseSettledResult<Awaited<R>>[]> {
  const settled = new Array<PromiseSettledResult<Awaited<R>>>(items.length);
  let next = 0;
  const takeTurns = async () => {
    while (next < items.length) {
      const at = next++;
      [settled[at]] = await Promise.allSettled([run(items[at])]);
    }
  };
  const lines = Math.max(1, Math.min(most ?? items.length, items.length));
  await Promise.all(Array.from({ length: lines }, takeTurns));
  return settled;
}

/**
 * Execute multiple container steps concurrently within a single Temporal activity (ADR-050)
 *
 * All steps are attempted regardless of individual failures, at most `max_parallel` at once.
 * With `cancel_on_failure` the first step that fails ends those still running, and those not
 * started stay so; each of them is answered as failed, naming the step that failed first.
 * The completion strategy is then evaluated to determine the overall outcome:
 *   - all_succeed  — every step must exit with code 0; any non-zero exit throws
 *   - any_succeed  — at least one step must exit with code 0; all-failed throws
 *   - best_effort  — always resolves; per-step failures are surfaced in the output
 *
 * With `own_time_ends_at`, as for a single step, a step that failed or was
 * refused after it fails the activity whatever the strategy: its state's bound
 * was over. A cancellation stays one.
 */
export async function executeParallelContainerRunActivity(params: {
  execution_id: string;
  state_name: string;
  steps: ContainerRunConfig[];
  completion: "all_succeed" | "any_succeed" | "best_effort";
  max_parallel?: number;
  cancel_on_failure?: boolean;
  image_pull_policy?: string;
  securityContextName?: string;
  tenant_id?: string;
  /** The most the steps' answer may weigh, all of them together. */
  most_answered?: number;
  own_time_ends_at?: number;
}): Promise<{
  results: Array<{
    name: string;
    exit_code: number;
    stdout: string;
    stderr: string;
    duration_ms: number;
  }>;
  overall_success: boolean;
  succeeded: number;
  failed: number;
  completion: "all_succeed" | "any_succeed" | "best_effort";
}> {
  logger.info(
    {
      state_name: params.state_name,
      step_count: params.steps.length,
      completion: params.completion,
    },
    "Executing parallel container run activity",
  );

  startsWithin(params.own_time_ends_at);
  let late: unknown;

  // The steps of one state share its call; the core tells them by name.
  const call = containerStepCall();
  let failedFirst: string | undefined;
  const others = new AbortController();
  const failed = (name: string) => {
    if (!params.cancel_on_failure || failedFirst !== undefined) return;
    failedFirst = name;
    others.abort();
  };
  const cancelledByOther = () =>
    new Error(`cancelled: step '${failedFirst}' failed first`);
  const settled = await whileBeating((signal) => {
    const ends = !params.cancel_on_failure
      ? signal
      : signal
        ? AbortSignal.any([signal, others.signal])
        : others.signal;
    const runStep = async (step: ContainerRunConfig) => {
      // What happened while the step waited for its turn.
      if (signal?.aborted) throw signal.reason;
      if (failedFirst !== undefined) throw cancelledByOther();
      try {
        startsWithin(params.own_time_ends_at);
      } catch (error) {
        late ??= error;
        throw error;
      }
      const request: ExecuteContainerRunRequest = {
        execution_id: params.execution_id,
        state_name: params.state_name,
        name: step.name,
        image: step.image,
        image_pull_policy: params.image_pull_policy,
        command: step.command,
        env: step.env,
        workdir: step.workdir,
        volumes: step.volumes,
        resources: resourcesUntil(step.resources, params.own_time_ends_at),
        registry_credentials: step.registry_credentials,
        shell: step.shell ?? false,
        max_attempts: 1,
        tenant_id: params.tenant_id || undefined,
        security_context_name: params.securityContextName,
        // The run each step is placed on the network of (AEGIS ADR-169 D8).
        workflow_execution_id: params.execution_id,
        network: step.network,
        cache: step.cache,
        artifacts: step.artifacts,
        // The step's declared user and read-only root (AEGIS ADR-087 D5,
        // aegis-architecture ITEM-7), as the ContainerRun path sends them.
        run_as_user: step.run_as_user,
        read_only_root_filesystem: step.read_only_root_filesystem ?? false,
      };
      try {
        const response = await aegisRuntimeClient.executeContainerRun(
          request,
          call,
          ends,
          params.own_time_ends_at,
        );
        if (response.exit_code !== 0) failed(step.name);
        return { name: step.name, ...response };
      } catch (error) {
        if (signal?.aborted || error instanceof CancelledFailure) throw error;
        if (failedFirst !== undefined) throw cancelledByOther();
        if (isOver(params.own_time_ends_at)) {
          late ??= stepFailure(error, params.own_time_ends_at);
        }
        failed(step.name);
        throw error;
      }
    };
    return allSettledInTurn(params.steps, params.max_parallel, runStep);
  });
  if (late) throw late;

  const results = settled.map((r, i) => {
    if (r.status === "fulfilled") {
      return r.value;
    }
    // Rejected promise — surface as a non-zero exit code so transition conditions can route on it
    logger.error(
      { step: params.steps[i].name, error: r.reason },
      "Parallel container step failed with exception",
    );
    return {
      name: params.steps[i].name,
      exit_code: 1,
      stdout: "",
      stderr: r.reason instanceof Error ? r.reason.message : String(r.reason),
      duration_ms: 0,
    };
  });

  const successCount = results.filter((r) => r.exit_code === 0).length;

  let overall_success: boolean;
  switch (params.completion) {
    case "all_succeed":
      overall_success = successCount === results.length;
      break;
    case "any_succeed":
      overall_success = successCount > 0;
      break;
    case "best_effort":
    default:
      overall_success = true;
      break;
  }

  logger.info(
    {
      state_name: params.state_name,
      total: results.length,
      succeeded: successCount,
      failed: results.length - successCount,
      completion: params.completion,
      overall_success,
    },
    "Parallel container run activity completed",
  );

  return fitted(
    {
      results,
      overall_success,
      succeeded: successCount,
      failed: results.length - successCount,
      completion: params.completion,
    },
    params.most_answered,
  );
}

/**
 * Start a container state's services before its steps (AEGIS ADR-169, Update
 * of 2026-12-19, where a service is declared). A service that does not start
 * fails the state with the orchestrator's reason, "service <name> of state
 * <STATE> did not start: <reason>", and is not retried: the orchestrator has
 * removed every service of the state by then.
 */
export async function startStateServicesActivity(
  params: StartStateServicesRequest,
): Promise<{ services: Array<{ name: string; address: string }> }> {
  try {
    return await aegisRuntimeClient.startStateServices(params);
  } catch (error) {
    throw refusalOf(error, "StateServicesNotStarted");
  }
}

/** Remove a container state's services when it ends, whatever its outcome. */
export async function stopStateServicesActivity(
  params: StopStateServicesRequest,
): Promise<{ removed: number }> {
  return await aegisRuntimeClient.stopStateServices(params);
}

// Ensure all activities are exported for Temporal Worker
export const activities = {
  startStateServicesActivity,
  stopStateServicesActivity,
  executeAgentActivity,
  agentRunLimitSecondsActivity,
  validateOutputActivity,
  executeParallelAgentsActivity,
  storeTrajectoryPatternActivity,
  fetchWorkflowDefinition,
  publishEventActivity,
  executeContainerRunActivity,
  executeParallelContainerRunActivity,
  createEphemeralWorkspaceActivity,
  destroyWorkspaceVolumeActivity,
  executeOutputHandlerActivity,
  fireScheduleActivity,
};

export {
  fetchWorkflowDefinition,
  publishEventActivity,
  executeOutputHandlerActivity,
  fireScheduleActivity,
};

/**
 * Answer the queue of this worker's own node, to which a run's image builds
 * are then sent (AEGIS ADR-174 D6). Only the workers beside the build hosts of
 * the run's tenant poll the queue this is asked on, so the first to take it is
 * the run's build host.
 */
export async function chooseBuildHostActivity(): Promise<{
  task_queue: string;
}> {
  const task_queue = advertisedNodeTaskQueue();
  if (!task_queue) {
    throw ApplicationFailure.nonRetryable(
      "this worker polls no queue of its node's own (AEGIS_NODE_ID), so its node takes no image build",
      "NoNodeQueue",
    );
  }
  return { task_queue };
}

/**
 * Answer the queue of this worker's own node, when it polls one: the node a
 * state with services is then kept on. Asked on the run's queue, so any
 * member may answer.
 */
export async function chooseStateNodeActivity(): Promise<{
  task_queue?: string;
}> {
  const task_queue = advertisedNodeTaskQueue();
  return task_queue ? { task_queue } : {};
}

/** A container state that takes room on a server, or gives it back. */
export interface StepRoomRequest {
  workflow_execution_id: string;
  state_name: string;
  tenant_id?: string;
  /** The one server it may run on: the host of its unpushed image. */
  only_node?: string;
}

/**
 * Where a container state stands: on `node_id`, or on whichever server takes
 * it when none is named; waiting, to ask again after `wait_seconds`; or
 * `refused`, with the orchestrator's sentence.
 */
export interface StepRoomAnswer {
  node_id?: string;
  wait_seconds?: number;
  refused?: string;
}

/**
 * Take room on a server for a container state (AEGIS ADR-152, Update
 * `steps-by-size-2026-12-23`). The orchestrator reads what the state asks for
 * from the run's manifest and answers at once. Asking again changes nothing.
 */
export async function takeStepRoomActivity(
  params: StepRoomRequest,
): Promise<StepRoomAnswer> {
  const answer = await aegisRuntimeClient.runHostAction(
    {
      workflow_execution_id: params.workflow_execution_id,
      action: "step_room_take",
      args_json: JSON.stringify(
        params.only_node ? { only_node: params.only_node } : {},
      ),
      state_name: params.state_name,
    },
    params.tenant_id || undefined,
  );
  const result = (JSON.parse(answer.result_json || "null") ?? {}) as {
    node_id?: string;
    wait_seconds?: number;
  };
  if (answer.ok) return result.node_id ? { node_id: result.node_id } : {};
  if (typeof result.wait_seconds === "number") {
    logger.info(
      {
        workflow_execution_id: params.workflow_execution_id,
        state_name: params.state_name,
        waits_for: answer.sentence,
      },
      "A container state waits for room on a server",
    );
    return { wait_seconds: result.wait_seconds };
  }
  return {
    refused:
      answer.sentence || `state ${params.state_name} was given no room to run`,
  };
}

/** Give back the room of a container state that has ended. */
export async function giveBackStepRoomActivity(
  params: StepRoomRequest,
): Promise<void> {
  await aegisRuntimeClient.runHostAction(
    {
      workflow_execution_id: params.workflow_execution_id,
      action: "step_room_give_back",
      args_json: "{}",
      state_name: params.state_name,
    },
    params.tenant_id || undefined,
  );
}

/** An image build's outcome by the short name the workflow reads. */
const IMAGE_BUILD_OUTCOMES: Record<string, ImageBuildAnswer["outcome"]> = {
  IMAGE_BUILD_OUTCOME_BUILT: "built",
  IMAGE_BUILD_OUTCOME_REFUSED: "refused",
  IMAGE_BUILD_OUTCOME_FAILED: "failed",
  IMAGE_BUILD_OUTCOME_TIMED_OUT: "timed_out",
};

/** How often an image build's activity heartbeats while its call is open. */
const IMAGE_BUILD_HEARTBEAT_INTERVAL_MS = 30_000;

/**
 * Run an ImageBuild state (AEGIS ADR-174) through RunImageBuild: the
 * orchestrator builds the rendered build on its node's rootless engine and
 * re-checks every rule the manifest's registration did. A refusal, a failed
 * build and a timeout are answered, not thrown; only a transport error
 * throws, so the activity's retries cover it alone. The activity heartbeats
 * while the call is open, its wait for another build included, and ends the
 * call when it is cancelled, so no build is made for a state that is over. A
 * field the
 * state did not set is not sent, and a field the orchestrator did not set is absent
 * from the answer, never "".
 */
export async function runImageBuildActivity(
  params: Omit<ImageBuildConfig, "platforms" | "build_args"> & {
    workflow_execution_id: string;
    state_name: string;
    platforms: string[];
    build_args: Record<string, string>;
    timeout: string;
    tenant_id?: string;
    /** The most the answer may weigh, its log included. */
    most_answered?: number;
  },
): Promise<ImageBuildAnswer> {
  logger.info(
    {
      workflow_execution_id: params.workflow_execution_id,
      state_name: params.state_name,
    },
    "Executing image build activity",
  );

  const request: RunImageBuildRequest = {
    workflow_execution_id: params.workflow_execution_id,
    state_name: params.state_name,
    name: params.name,
    source: { tree: params.source.tree, revision: params.source.revision },
    context: params.context,
    file: params.file,
    platforms: params.platforms,
    build_args: params.build_args,
    destination: params.destination,
    timeout: params.timeout,
  };
  if (params.target) request.target = params.target;
  if (params.network) request.network = params.network;

  const activity = currentActivityContext();
  const heartbeats = activity
    ? setInterval(() => activity.heartbeat(), IMAGE_BUILD_HEARTBEAT_INTERVAL_MS)
    : undefined;
  const response = await aegisRuntimeClient
    .runImageBuild(
      request,
      params.tenant_id || undefined,
      activity?.cancellationSignal,
    )
    .catch((error: unknown) => {
      const signal = activity?.cancellationSignal;
      throw signal?.aborted ? (signal.reason ?? error) : error;
    })
    .finally(() => {
      if (heartbeats) clearInterval(heartbeats);
    });

  const answer: ImageBuildAnswer = {
    outcome: IMAGE_BUILD_OUTCOMES[response.outcome] ?? "unspecified",
    node_id: response.node_id ?? "",
    duration_ms: Number(response.duration_ms ?? 0),
    log: response.log ?? "",
  };
  for (const key of [
    "image",
    "image_id",
    "registry",
    "digest",
    "sentence",
  ] as const) {
    if (response[key]) answer[key] = response[key];
  }
  // AEGIS ADR-174 D6: an image is kept on this node unless it is pushed; the
  // queue only this node's worker polls lets the run's later states follow it.
  const nodeQueue = advertisedNodeTaskQueue();
  if (answer.outcome === "built" && nodeQueue) answer.task_queue = nodeQueue;
  return fitted(answer, params.most_answered);
}
