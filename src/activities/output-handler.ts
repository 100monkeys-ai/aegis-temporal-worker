import { logger } from "../logger.js";
import { aegisRuntimeClient } from "../grpc/client.js";

export interface OutputHandlerActivityInput {
  /** The agent execution the handler follows; empty for a state with none
   *  (ParallelAgents, ContainerRun). */
  executionId: string;
  /** The workflow execution the handler belongs to (security audit 015 D). */
  workflowExecutionId: string;
  tenantId: string;
  finalOutput: string;
  handlerConfigJson: string;
  intent: string;
}

/**
 * Invokes the output handler for an agent execution or workflow state.
 * Delegates to the orchestrator gRPC InvokeOutputHandler RPC (ADR-103).
 */
export async function executeOutputHandlerActivity(
  input: OutputHandlerActivityInput,
): Promise<string | null> {
  const config = JSON.parse(input.handlerConfigJson) as { type: string };
  logger.info(
    {
      execution_id: input.executionId,
      tenant_id: input.tenantId,
      handler_type: config.type,
    },
    "[OutputHandler] Invoking handler",
  );

  const response = await aegisRuntimeClient.invokeOutputHandler({
    execution_id: input.executionId,
    workflow_execution_id: input.workflowExecutionId,
    tenant_id: input.tenantId,
    final_output: input.finalOutput,
    handler_config_json: input.handlerConfigJson,
    intent: input.intent,
  });

  if (!response.success) {
    throw new Error(
      `Output handler failed for execution ${input.executionId}: ${response.error}`,
    );
  }

  logger.info(
    {
      execution_id: input.executionId,
      handler_type: config.type,
      result: response.result,
    },
    "[OutputHandler] Handler completed successfully",
  );

  // AEGIS DEC-103 CLAUSE-857 (ADR-103 D2): a webhook records its delivery
  // and leaves the state's output unchanged. Only an agent, container or
  // mcp_tool handler's result becomes the output. The orchestrator answers a
  // webhook with an empty result, which is not null and would replace the
  // output with "".
  if (config.type === "webhook") {
    return null;
  }

  return response.result ?? null;
}
