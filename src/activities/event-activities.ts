import { logger } from "../logger.js";
import { getServiceToken } from "../auth/token-manager.js";
import { bearerHeaders } from "../auth/bearer.js";

export interface PublishEventParams {
  event_type: string;
  execution_id: string;
  parent_execution_id?: string;
  temporal_sequence_number: number;
  workflow_id?: string;
  state_name?: string;
  output?: any;
  error?: string;
  iteration_number?: number;
  final_blackboard?: any;
  final_output?: any;
  artifacts?: string[];
  timestamp?: string;
  /** The words a Human gate takes, in order; empty for any answer (HumanInputRequested). */
  responses?: string[];
  /** When a Human gate stops waiting, ISO 8601 (HumanInputRequested). */
  expires_at?: string;
  /** The `needs` states the run never reached (WorkflowExecutionCompleted). */
  skipped_states?: string[];
}

/**
 * How long one publish waits, for its service token and the orchestrator's
 * answer together, before it gives up and throws, so Temporal retries it:
 * under the activity's one-minute start-to-close. Run f6e31891's publish
 * waited all ten minutes of the old start-to-close on a POST nothing answered
 * (2026-12-13); execution eea94d78's waited on its token, which this deadline
 * did not cover (2026-12-19).
 */
export const PUBLISH_EVENT_TIMEOUT_MS = 30_000;

/**
 * Publish a workflow event to the AEGIS Rust orchestrator backend.
 * Uses native fetch to send HTTP POST request to /v1/temporal-events.
 */
export async function publishEventActivity(
  params: PublishEventParams,
): Promise<void> {
  const orchestratorUrl =
    process.env.AEGIS_ORCHESTRATOR_URL || "http://localhost:8088";
  const endpoint = `${orchestratorUrl}/v1/temporal-events`;

  logger.info(
    { event_type: params.event_type, execution_id: params.execution_id },
    "Publishing Temporal event to backend",
  );

  // Ensure timestamp exists
  const payload = {
    ...params,
    timestamp: params.timestamp || new Date().toISOString(),
  };

  const controller = new AbortController();
  const timer = setTimeout(
    () =>
      controller.abort(
        new Error(
          `Orchestrator did not answer within ${PUBLISH_EVENT_TIMEOUT_MS} ms`,
        ),
      ),
    PUBLISH_EVENT_TIMEOUT_MS,
  );
  try {
    // The token is fetched under the same deadline as the POST: a token
    // endpoint that never answers must not hold the publish past it
    // (execution eea94d78, 2026-12-19).
    const token = await getServiceToken(controller.signal);
    const response = await fetch(endpoint, {
      method: "POST",
      headers: {
        "Content-Type": "application/json",
        ...bearerHeaders(token),
      },
      body: JSON.stringify(payload),
      signal: controller.signal,
    });

    if (!response.ok) {
      const errorText = await response.text();
      throw new Error(`Orchestrator returned ${response.status}: ${errorText}`);
    }
  } catch (caught) {
    // An abort rejects with the signal's reason, the timeout's error.
    const error = controller.signal.aborted ? controller.signal.reason : caught;
    logger.error(
      {
        error,
        event_type: params.event_type,
        execution_id: params.execution_id,
        timeout_ms: PUBLISH_EVENT_TIMEOUT_MS,
      },
      "Failed to publish event to orchestrator",
    );
    throw error;
  } finally {
    clearTimeout(timer);
  }
}
