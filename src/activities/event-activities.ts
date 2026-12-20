import { ApplicationFailure } from "@temporalio/activity";
import * as grpc from "@grpc/grpc-js";
import { logger } from "../logger.js";
import { executionEvents } from "../platform/client.js";

export interface PublishEventParams {
  event_type: string;
  execution_id: string;
  /** The run's tenant: the orchestrator checks it owns the run (ADR-171 D3). */
  tenant_id: string;
  temporal_sequence_number: number;
  parent_execution_id?: string;
  workflow_id?: string;
  state_name?: string;
  /** A ContainerRun step's name. */
  name?: string;
  image?: string;
  output?: any;
  error?: string;
  iteration_number?: number;
  max_visits?: number;
  actual_visits?: number;
  agent_id?: string;
  code_diff?: string;
  final_blackboard?: any;
  final_output?: any;
  artifacts?: string[];
  final_state?: string;
  timestamp?: string;
  child_execution_id?: string;
  child_workflow_id?: string;
  mode?: string;
  parent_state_name?: string;
  result_key?: string;
  prompt?: string;
  default_response?: string;
  /** The words a Human gate takes, in order; empty for any answer (HumanInputRequested). */
  responses?: string[];
  /** When a Human gate stops waiting, ISO 8601 (HumanInputRequested). */
  expires_at?: string;
  /** The `needs` states the run never reached (WorkflowExecutionCompleted). */
  skipped_states?: string[];
  exit_code?: number;
  stderr?: string;
  duration_ms?: number;
  group?: string;
  holder_execution_id?: string;
  reason?: string;
}

/**
 * How long one publish waits for the orchestrator's answer before it gives
 * up and throws, so Temporal retries it: under the activity's one-minute
 * start-to-close. Run f6e31891's publish waited all ten minutes of the old
 * start-to-close on a call nothing answered (2026-12-13).
 */
export const PUBLISH_EVENT_TIMEOUT_MS = 30_000;

/** A JSON value as the proto carries it; `undefined` becomes `null`. */
function json(value: unknown): string {
  return JSON.stringify(value ?? null);
}

function optionalJson(value: unknown): string | undefined {
  return value === undefined ? undefined : JSON.stringify(value);
}

/** The event's oneof arm, by event type. */
function eventArm(params: PublishEventParams): Record<string, unknown> {
  const p = params;
  const s = p.state_name ?? "";
  switch (p.event_type) {
    case "WorkflowExecutionStarted":
      return {
        workflow_execution_started: { workflow_id: p.workflow_id ?? "" },
      };
    case "WorkflowStateEntered":
      return { workflow_state_entered: { state_name: s } };
    case "WorkflowStateExited":
      return {
        workflow_state_exited: { state_name: s, output_json: json(p.output) },
      };
    case "WorkflowIterationStarted":
      return {
        workflow_iteration_started: {
          iteration_number: p.iteration_number ?? 0,
        },
      };
    case "WorkflowIterationCompleted":
      return {
        workflow_iteration_completed: {
          iteration_number: p.iteration_number ?? 0,
          output_json: json(p.output),
        },
      };
    case "WorkflowIterationFailed":
      return {
        workflow_iteration_failed: {
          iteration_number: p.iteration_number ?? 0,
          error: p.error ?? "",
        },
      };
    case "RefinementApplied":
      return {
        refinement_applied: {
          agent_id: p.agent_id ?? "",
          iteration_number: p.iteration_number ?? 0,
          code_diff: p.code_diff ?? "",
        },
      };
    case "WorkflowStateVisitLimitExceeded":
      return {
        workflow_state_visit_limit_exceeded: {
          state_name: s,
          max_visits: p.max_visits ?? 0,
          actual_visits: p.actual_visits ?? 0,
        },
      };
    case "WorkflowExecutionCompleted":
      return {
        workflow_execution_completed: {
          final_blackboard_json: json(p.final_blackboard),
          final_output_json: optionalJson(p.final_output),
          artifacts: p.artifacts ?? [],
          final_state: p.final_state,
          skipped_states: p.skipped_states ?? [],
        },
      };
    case "WorkflowExecutionFailed":
      return {
        workflow_execution_failed: {
          error: p.error ?? "",
          final_blackboard_json: optionalJson(p.final_blackboard),
          final_output_json: optionalJson(p.final_output),
          final_state: p.final_state,
        },
      };
    case "WorkflowExecutionCancelled":
      return {
        workflow_execution_cancelled: {
          reason: p.reason ?? "",
          final_blackboard_json: optionalJson(p.final_blackboard),
          final_state: p.final_state,
        },
      };
    case "WorkflowConcurrencyWaiting":
      return {
        workflow_concurrency_waiting: {
          group: p.group ?? "",
          holder_execution_id: p.holder_execution_id ?? "",
          state_name: p.state_name,
        },
      };
    case "SubworkflowTriggered":
      return {
        subworkflow_triggered: {
          child_execution_id: p.child_execution_id ?? "",
          child_workflow_id: p.child_workflow_id ?? "",
          mode: p.mode ?? "",
          parent_state_name: p.parent_state_name ?? "",
        },
      };
    case "SubworkflowCompleted":
      return {
        subworkflow_completed: {
          child_execution_id: p.child_execution_id ?? "",
          result_key: p.result_key ?? "",
        },
      };
    case "SubworkflowFailed":
      return {
        subworkflow_failed: {
          child_execution_id: p.child_execution_id ?? "",
          error: p.error ?? "",
        },
      };
    case "HumanInputRequested":
      return {
        human_input_requested: {
          state_name: s,
          prompt: p.prompt ?? "",
          default_response: p.default_response,
          responses: p.responses ?? [],
          expires_at: p.expires_at,
        },
      };
    case "ContainerRunStarted":
      return {
        container_run_started: {
          state_name: s,
          step_name: p.name ?? "",
          image: p.image ?? "",
        },
      };
    case "ContainerRunCompleted":
      return {
        container_run_completed: {
          state_name: s,
          step_name: p.name ?? "",
          exit_code: p.exit_code ?? 0,
          duration_ms: p.duration_ms ?? 0,
        },
      };
    case "ContainerRunFailed":
      return {
        container_run_failed: {
          state_name: s,
          step_name: p.name ?? "",
          exit_code: p.exit_code,
          error: p.error ?? p.stderr ?? "",
          duration_ms: p.duration_ms ?? 0,
        },
      };
    default:
      throw ApplicationFailure.nonRetryable(
        `the worker has no ExecutionEvents kind for ${p.event_type}`,
        "UnknownEventType",
      );
  }
}

/** The `ExecutionEvents.Publish` request for one event. */
export function publishRequest(
  params: PublishEventParams,
): Record<string, unknown> {
  if (!params.tenant_id) {
    throw ApplicationFailure.nonRetryable(
      `event ${params.event_type} of run ${params.execution_id} names no tenant: the orchestrator refuses a run's event without its tenant`,
      "NoTenant",
    );
  }
  return {
    execution_id: params.execution_id,
    tenant_id: params.tenant_id,
    sequence: params.temporal_sequence_number,
    observed_at: params.timestamp || new Date().toISOString(),
    ...eventArm(params),
  };
}

/** Refusals no retry changes. Everything else is retried by Temporal. */
const FINAL = new Set([
  grpc.status.INVALID_ARGUMENT,
  grpc.status.NOT_FOUND,
  grpc.status.PERMISSION_DENIED,
  grpc.status.UNAUTHENTICATED,
  grpc.status.UNIMPLEMENTED,
]);

/**
 * Publish a run's event to the orchestrator's `ExecutionEvents` over the
 * platform listener, with the worker's platform certificate (AEGIS ADR-170,
 * ADR-171). An event the orchestrator has already applied answers
 * `repeated`, so a retried publish is harmless.
 */
export async function publishEventActivity(
  params: PublishEventParams,
): Promise<void> {
  const request = publishRequest(params);
  try {
    const answer = await executionEvents().publish(
      request,
      PUBLISH_EVENT_TIMEOUT_MS,
    );
    logger.info(
      {
        event_type: params.event_type,
        execution_id: params.execution_id,
        sequence: params.temporal_sequence_number,
        repeated: answer.repeated,
      },
      "run event published",
    );
  } catch (caught) {
    const error = caught as grpc.ServiceError;
    logger.error(
      {
        error,
        code: error.code,
        event_type: params.event_type,
        execution_id: params.execution_id,
        sequence: params.temporal_sequence_number,
      },
      "the orchestrator did not take the run's event",
    );
    if (FINAL.has(error.code)) {
      throw ApplicationFailure.nonRetryable(
        `ExecutionEvents refused event ${params.temporal_sequence_number} (${params.event_type}) of run ${params.execution_id}: ${error.details ?? error.message}`,
        "ExecutionEventRefused",
      );
    }
    throw error;
  }
}
