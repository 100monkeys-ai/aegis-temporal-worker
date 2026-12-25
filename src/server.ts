/**
 * HTTP Server for Workflow Registration API
 * Exposes endpoints for Rust orchestrator to register workflows
 */

import express, {
  type NextFunction,
  type Request,
  type Response,
} from "express";
import { config } from "./config.js";
import { logger } from "./logger.js";
import { database, WorkflowTenantConflictError } from "./database.js";
import { startupView } from "./startup.js";
import type { TemporalWorkflowDefinition } from "./types.js";
import { customExpressionErrors } from "./workflows/custom-expression.js";

const app = express();

// Middleware
app.use(express.json({ limit: "10mb" }));

function getSingleParam(param: string | string[] | undefined): string | null {
  if (typeof param === "string") {
    return param;
  }

  if (Array.isArray(param) && param.length > 0) {
    return param[0] ?? null;
  }

  return null;
}

export function isWorkflowDefinitionRegistrationPayload(
  definition: Partial<TemporalWorkflowDefinition> | null | undefined,
): definition is TemporalWorkflowDefinition {
  return Boolean(
    definition &&
    definition.workflow_id &&
    definition.tenant_id &&
    definition.name &&
    definition.version &&
    definition.states,
  );
}

// Health check endpoint: 503 until the worker can take work.
app.get("/health", (_req: Request, res: Response) => {
  const { ready, waiting_for } = startupView();
  res.status(ready ? 200 : 503).json({
    status: ready ? "healthy" : "starting",
    ...(waiting_for ? { waiting_for } : {}),
    timestamp: new Date().toISOString(),
  });
});

// Register workflow endpoint
// Called by Rust orchestrator after mapping Workflow domain object
app.post("/register-workflow", async (req: Request, res: Response) => {
  try {
    const definition = req.body as Partial<TemporalWorkflowDefinition>;

    // Validate definition
    if (!isWorkflowDefinitionRegistrationPayload(definition)) {
      return res.status(400).json({
        error: "Invalid workflow definition",
        message:
          "Missing required fields: workflow_id, tenant_id, name, version, or states",
      });
    }

    // ITEM-1467: a custom transition's expression must be one Handlebars
    // expression, never template source spliced into the worker's template.
    const expressionErrors = customExpressionErrors(definition.states);
    if (expressionErrors.length > 0) {
      return res.status(400).json({
        error: "Invalid workflow definition",
        message: expressionErrors.join("; "),
      });
    }

    logger.info(
      {
        workflow_id: definition.workflow_id,
        tenant_id: definition.tenant_id,
        name: definition.name,
        version: definition.version,
      },
      "Registering workflow",
    );

    // Save to database (for multi-worker coordination)
    await database.saveWorkflowDefinition(definition);

    logger.info(
      {
        workflow_id: definition.workflow_id,
        tenant_id: definition.tenant_id,
        name: definition.name,
        version: definition.version,
      },
      "Workflow registered successfully",
    );

    res.status(200).json({
      status: "registered",
      workflow_id: definition.workflow_id,
      tenant_id: definition.tenant_id,
      name: definition.name,
      version: definition.version,
    });
  } catch (error) {
    // AEGIS ITEM-198: the workflow_id is another tenant's; nothing was written.
    if (error instanceof WorkflowTenantConflictError) {
      return res.status(409).json({
        error: "Workflow belongs to another tenant",
        workflow_id: error.workflowId,
      });
    }
    logger.error({ error }, "Failed to register workflow");
    res.status(500).json({
      error: "Registration failed",
      message: error instanceof Error ? error.message : "Unknown error",
    });
  }
});

// Get workflow definition endpoint
// Called by Rust orchestrator to verify registration
app.get("/workflows/:id", async (req: Request, res: Response) => {
  try {
    const id = getSingleParam(req.params.id);

    if (!id) {
      return res.status(400).json({
        error: "Invalid workflow ID",
      });
    }

    const definition = await database.getWorkflowDefinition(id);

    if (!definition) {
      return res.status(404).json({
        error: "Workflow not found",
        workflow_id: id,
      });
    }

    res.json(definition);
  } catch (error) {
    logger.error(
      { error, workflow_id: req.params.id },
      "Failed to get workflow definition",
    );
    res.status(500).json({
      error: "Failed to retrieve workflow",
      message: error instanceof Error ? error.message : "Unknown error",
    });
  }
});

// List all workflows endpoint
app.get("/workflows", async (_req: Request, res: Response) => {
  try {
    const definitions = await database.getAllWorkflowDefinitions();

    res.json({
      total: definitions.length,
      workflows: definitions.map((def) => ({
        workflow_id: def.workflow_id,
        name: def.name,
        version: def.version,
        state_count: Object.keys(def.states).length,
      })),
    });
  } catch (error) {
    logger.error({ error }, "Failed to list workflows");
    res.status(500).json({
      error: "Failed to list workflows",
      message: error instanceof Error ? error.message : "Unknown error",
    });
  }
});

// Delete workflow endpoint
app.delete("/workflows/:id", async (req: Request, res: Response) => {
  try {
    const id = getSingleParam(req.params.id);

    if (!id) {
      return res.status(400).json({
        error: "Invalid workflow ID",
      });
    }

    await database.deleteWorkflowDefinition(id);

    logger.info({ workflow_id: id }, "Workflow deleted");

    res.status(200).json({
      status: "deleted",
      workflow_id: id,
    });
  } catch (error) {
    logger.error(
      { error, workflow_id: req.params.id },
      "Failed to delete workflow",
    );
    res.status(500).json({
      error: "Failed to delete workflow",
      message: error instanceof Error ? error.message : "Unknown error",
    });
  }
});

// Error handling middleware
app.use((err: Error, _req: Request, res: Response, _next: NextFunction) => {
  logger.error({ err }, "Unhandled error in HTTP server");
  res.status(500).json({
    error: "Internal server error",
    message: err.message,
  });
});

export function startServer(): void {
  app.listen(config.http.port, config.http.host, () => {
    logger.info(
      { host: config.http.host, port: config.http.port },
      "HTTP server started - ready to accept workflow registrations",
    );
  });
}

export { app };
