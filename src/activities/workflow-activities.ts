import { database } from "../database.js";
import { logger } from "../logger.js";
import type { TemporalWorkflowDefinition } from "../types.js";

/**
 * Fetch a workflow definition by UUID from the database, as a run of
 * `tenantId` may see it: the tenant's own or a global one. Another tenant's
 * definition is not found (AEGIS ITEM-93, ADR-076), so a Subworkflow naming
 * it by its id runs nothing.
 * This activity runs in the Node.js environment (outside the sandbox),
 * so it has access to the database.
 */
export async function fetchWorkflowDefinition(
  workflowId: string,
  tenantId: string,
): Promise<TemporalWorkflowDefinition> {
  logger.info(
    { workflow_id: workflowId, tenant_id: tenantId },
    "Fetching workflow definition from database",
  );

  try {
    const definition = await database.getWorkflowDefinitionForTenant(
      workflowId,
      tenantId,
    );

    if (!definition) {
      throw new Error(`Workflow definition not found: ${workflowId}`);
    }

    return definition;
  } catch (error) {
    logger.error(
      { error, workflow_id: workflowId },
      "Failed to fetch workflow definition",
    );
    throw error;
  }
}
