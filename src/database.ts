/**
 * PostgreSQL Database Client
 * Manages workflow definition persistence for multi-worker coordination
 */

import { createHash } from "node:crypto";
import pkg from "pg";
const { Pool } = pkg;
import { config } from "./config.js";
import { logger } from "./logger.js";
import type { TemporalWorkflowDefinition } from "./types.js";

/**
 * A registration named a `workflow_id` whose stored definition belongs to
 * another tenant (AEGIS ITEM-198). Nothing was written.
 */
export class WorkflowTenantConflictError extends Error {
  constructor(
    readonly workflowId: string,
    readonly tenantId: string,
  ) {
    super(
      `Workflow ${workflowId} is registered to another tenant; tenant ${tenantId} cannot overwrite it`,
    );
    this.name = "WorkflowTenantConflictError";
  }
}

/** How long a query waits for a connection. */
export const CONNECTION_TIMEOUT_MS = 10_000;

/**
 * How long a query waits for its answer. With the wait for a connection it
 * stays under the 30 s aegis-core waits for a registration, so the core is
 * answered why it failed (zaru ITEM-1793). The driver enforces it, not
 * PostgreSQL: a dead connection carries no `statement_timeout` back, and
 * PgBouncer refuses one set at startup. The pool drops a connection whose
 * query ran out of time.
 */
export const QUERY_TIMEOUT_MS = 15_000;

export class Database {
  private pool: pkg.Pool;

  constructor({ queryTimeoutMs = QUERY_TIMEOUT_MS } = {}) {
    this.pool = new Pool({
      connectionString: config.database.url,
      max: 20,
      idleTimeoutMillis: 0,
      connectionTimeoutMillis: CONNECTION_TIMEOUT_MS,
      query_timeout: queryTimeoutMs,
      keepAlive: true,
    });

    // By message and code: the driver sets the connection's client on the
    // error, which is more than the line needs.
    this.pool.on("error", (err) => {
      logger.error(
        { message: err.message, code: (err as { code?: unknown }).code },
        "Unexpected database error",
      );
    });
  }

  async connect(): Promise<void> {
    try {
      const client = await this.pool.connect();
      await client.query("SELECT NOW()");
      client.release();
      logger.info("Database connected successfully");
    } catch (error) {
      logger.error({ error }, "Failed to connect to database");
      throw error;
    }
  }

  async disconnect(): Promise<void> {
    await this.pool.end();
    logger.info("Database connection closed");
  }

  /**
   * Save workflow definition to database
   * Used for multi-worker coordination (all workers can load all definitions)
   */
  async saveWorkflowDefinition(
    definition: TemporalWorkflowDefinition,
  ): Promise<void> {
    const query = `
      INSERT INTO workflow_definitions (
        workflow_id,
        tenant_id,
        name,
        version,
        scope,
        definition,
        registered_at,
        definition_hash
      )
      VALUES ($1, $2, $3, $4, $5, $6, NOW(), $7)
      ON CONFLICT (workflow_id)
      DO UPDATE SET
        name = EXCLUDED.name,
        version = EXCLUDED.version,
        scope = EXCLUDED.scope,
        definition = EXCLUDED.definition,
        registered_at = NOW(),
        definition_hash = EXCLUDED.definition_hash
      WHERE workflow_definitions.tenant_id = EXCLUDED.tenant_id
    `;

    const definitionHash = this.hashDefinition(definition);

    let written: number | null;
    try {
      const result = await this.pool.query(query, [
        definition.workflow_id,
        definition.tenant_id,
        definition.name,
        definition.version,
        definition.scope || "tenant",
        JSON.stringify(definition),
        definitionHash,
      ]);
      written = result.rowCount;
    } catch (error) {
      logger.error(
        {
          error,
          workflow_id: definition.workflow_id,
          tenant_id: definition.tenant_id,
          name: definition.name,
          version: definition.version,
        },
        "Failed to save workflow definition",
      );
      throw error;
    }

    // AEGIS ITEM-198: the conflict key is workflow_id alone, and the update is
    // guarded by the stored tenant. A row another tenant owns is left as it
    // was, no row is written, and the registration is refused.
    if (written === 0) {
      logger.warn(
        {
          workflow_id: definition.workflow_id,
          tenant_id: definition.tenant_id,
        },
        "Refused a workflow registration over another tenant's definition",
      );
      throw new WorkflowTenantConflictError(
        definition.workflow_id,
        definition.tenant_id,
      );
    }

    logger.info(
      {
        workflow_id: definition.workflow_id,
        tenant_id: definition.tenant_id,
        name: definition.name,
        version: definition.version,
      },
      "Workflow definition saved to database",
    );
  }

  /**
   * Load workflow definition by ID
   */
  async getWorkflowDefinition(
    workflowId: string,
  ): Promise<TemporalWorkflowDefinition | null> {
    const query =
      "SELECT definition FROM workflow_definitions WHERE workflow_id = $1";

    try {
      const result = await this.pool.query(query, [workflowId]);
      if (result.rows.length === 0) {
        return null;
      }
      return result.rows[0].definition as TemporalWorkflowDefinition;
    } catch (error) {
      logger.error(
        { error, workflow_id: workflowId },
        "Failed to load workflow definition",
      );
      throw error;
    }
  }

  /**
   * Load a workflow definition by ID as a run of `tenantId` may see it: the
   * tenant's own or a global one (AEGIS ADR-076). Another tenant's definition
   * answers null, so no run loads it by its id alone (AEGIS ITEM-93).
   */
  async getWorkflowDefinitionForTenant(
    workflowId: string,
    tenantId: string,
  ): Promise<TemporalWorkflowDefinition | null> {
    const query =
      "SELECT definition FROM workflow_definitions WHERE workflow_id = $1 AND (tenant_id = $2 OR scope = 'global')";

    try {
      const result = await this.pool.query(query, [workflowId, tenantId]);
      if (result.rows.length === 0) {
        return null;
      }
      return result.rows[0].definition as TemporalWorkflowDefinition;
    } catch (error) {
      logger.error(
        { error, workflow_id: workflowId, tenant_id: tenantId },
        "Failed to load workflow definition",
      );
      throw error;
    }
  }

  /**
   * Load all workflow definitions
   * Called on worker startup to register all workflows
   */
  async getAllWorkflowDefinitions(): Promise<TemporalWorkflowDefinition[]> {
    const query =
      "SELECT definition FROM workflow_definitions ORDER BY registered_at DESC";

    try {
      const result = await this.pool.query(query);
      return result.rows.map(
        (row) => row.definition as TemporalWorkflowDefinition,
      );
    } catch (error) {
      logger.error({ error }, "Failed to load all workflow definitions");
      throw error;
    }
  }

  /**
   * Delete workflow definition
   */
  async deleteWorkflowDefinition(workflowId: string): Promise<void> {
    const query = "DELETE FROM workflow_definitions WHERE workflow_id = $1";

    try {
      await this.pool.query(query, [workflowId]);
      logger.info({ workflow_id: workflowId }, "Workflow definition deleted");
    } catch (error) {
      logger.error(
        { error, workflow_id: workflowId },
        "Failed to delete workflow definition",
      );
      throw error;
    }
  }

  /**
   * SHA-256 of the definition with every object's keys in order, so that the
   * order they arrived in does not change it (AEGIS DEC-69 clause 2).
   */
  private hashDefinition(definition: TemporalWorkflowDefinition): string {
    const canonical = JSON.stringify(definition, (_key, value) =>
      value && typeof value === "object" && !Array.isArray(value)
        ? Object.fromEntries(
            Object.entries(value).sort(([a], [b]) => (a < b ? -1 : 1)),
          )
        : value,
    );
    return createHash("sha256").update(canonical).digest("hex");
  }
}

// Singleton instance
export const database = new Database();
