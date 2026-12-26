import { beforeEach, describe, expect, it, vi } from "vitest";

const queryMock = vi.fn();
const onMock = vi.fn();
const endMock = vi.fn();
const connectMock = vi.fn();

vi.mock("pg", () => ({
  default: {
    Pool: vi.fn().mockImplementation(function MockPool() {
      return {
        query: queryMock,
        on: onMock,
        end: endMock,
        connect: connectMock,
      };
    }),
  },
}));

describe("Database.saveWorkflowDefinition", () => {
  beforeEach(() => {
    vi.clearAllMocks();
    vi.resetModules();
    vi.stubEnv("DATABASE_URL", "postgresql://aegis:aegis@localhost:5432/aegis");
  });

  it("persists workflow definitions with tenant-aware upsert fields", async () => {
    const { Database } = await import("./database.js");

    queryMock.mockResolvedValueOnce({ rows: [] });

    const database = new Database();
    await database.saveWorkflowDefinition({
      workflow_id: "wf-1",
      tenant_id: "local",
      name: "builtin-workflow-generator",
      version: "1.0.0",
      initial_state: "START",
      context: {},
      states: {
        START: {
          kind: "System",
          command: "echo ok",
          transitions: [],
        },
      },
    });

    expect(queryMock).toHaveBeenCalledTimes(1);
    const [sql, params] = queryMock.mock.calls[0] as [string, unknown[]];

    expect(sql).toContain("tenant_id");
    expect(sql).toContain("version");
    expect(sql).toContain("ON CONFLICT (workflow_id)");
    expect(params).toEqual([
      "wf-1",
      "local",
      "builtin-workflow-generator",
      "1.0.0",
      "tenant",
      expect.any(String),
      expect.any(String),
    ]);
  });

  // AEGIS DEC-69 clause 2: equal definitions have equal hashes, whatever the
  // order of their keys, and a changed definition has another.
  it("hashes a definition by its content", async () => {
    const { Database } = await import("./database.js");
    const database = new Database();
    const hashOf = async (name: string, context: Record<string, unknown>) => {
      queryMock.mockResolvedValueOnce({ rows: [], rowCount: 1 });
      await database.saveWorkflowDefinition({
        workflow_id: "wf-1",
        tenant_id: "local",
        name,
        version: "1.0.0",
        initial_state: "START",
        context,
        states: {},
      });
      return (queryMock.mock.lastCall as [string, unknown[]])[1][6];
    };

    const hash = await hashOf("Aa", { a: { b: 1, c: [2, 3] }, d: 4 });
    expect(hash).toMatch(/^[0-9a-f]{64}$/);
    expect(await hashOf("Aa", { d: 4, a: { c: [2, 3], b: 1 } })).toBe(hash);
    expect(await hashOf("Aa", { a: { b: 1, c: [3, 2] }, d: 4 })).not.toBe(hash);
    // "Aa" and "BB" are equal to the 32-bit string hash this replaced.
    expect(await hashOf("BB", { a: { b: 1, c: [2, 3] }, d: 4 })).not.toBe(hash);
  });

  // AEGIS ITEM-198: the upsert is keyed on workflow_id alone, so it must only
  // update a row the registering tenant already owns; a registration naming
  // another tenant's workflow_id writes no row and is refused.
  it("updates only a row the registering tenant owns", async () => {
    const { Database } = await import("./database.js");

    queryMock.mockResolvedValueOnce({ rows: [], rowCount: 1 });

    const database = new Database();
    await database.saveWorkflowDefinition({
      workflow_id: "wf-1",
      tenant_id: "tenant-a",
      name: "wf",
      version: "1.0.0",
      initial_state: "START",
      context: {},
      states: {
        START: { kind: "System", command: "echo ok", transitions: [] },
      },
    });

    const [sql] = queryMock.mock.calls[0] as [string, unknown[]];
    expect(sql).toMatch(
      /DO UPDATE SET[\s\S]*WHERE workflow_definitions\.tenant_id = EXCLUDED\.tenant_id/,
    );
  });

  it("refuses a registration whose workflow_id another tenant owns", async () => {
    const { Database } = await import("./database.js");

    // The tenant guard on DO UPDATE matched no row: nothing was written.
    queryMock.mockResolvedValueOnce({ rows: [], rowCount: 0 });

    const database = new Database();
    await expect(
      database.saveWorkflowDefinition({
        workflow_id: "wf-owned-by-tenant-b",
        tenant_id: "tenant-a",
        name: "wf",
        version: "1.0.0",
        initial_state: "START",
        context: {},
        states: {
          START: { kind: "System", command: "echo ok", transitions: [] },
        },
      }),
    ).rejects.toMatchObject({ name: "WorkflowTenantConflictError" });
  });
});

// AEGIS ITEM-93: a run loads a definition only within its own tenant, or a
// global one (AEGIS ADR-076), never another tenant's by its id alone.
describe("Database.getWorkflowDefinitionForTenant", () => {
  beforeEach(() => {
    vi.clearAllMocks();
    vi.resetModules();
    vi.stubEnv("DATABASE_URL", "postgresql://aegis:aegis@localhost:5432/aegis");
  });

  it("selects the definition within the tenant or the global scope", async () => {
    const { Database } = await import("./database.js");

    queryMock.mockResolvedValueOnce({ rows: [] });

    const database = new Database();
    const definition = await database.getWorkflowDefinitionForTenant(
      "wf-b",
      "tenant-a",
    );

    expect(definition).toBeNull();
    expect(queryMock).toHaveBeenCalledTimes(1);
    const [sql, params] = queryMock.mock.calls[0] as [string, unknown[]];
    expect(sql).toContain("workflow_id = $1");
    expect(sql).toContain("tenant_id = $2");
    expect(sql).toContain("scope = 'global'");
    expect(params).toEqual(["wf-b", "tenant-a"]);
  });
});
