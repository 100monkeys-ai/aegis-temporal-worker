import { beforeEach, describe, expect, it, vi } from "vitest";

const queryMock = vi.fn();
const scopedQueryMock = vi.fn();

vi.mock("../database.js", () => ({
  database: {
    getWorkflowDefinition: queryMock,
    getWorkflowDefinitionForTenant: scopedQueryMock,
    getWorkflowDefinitionByName: vi.fn(),
  },
}));

vi.mock("../logger.js", () => ({
  logger: {
    info: vi.fn(),
    error: vi.fn(),
    warn: vi.fn(),
    debug: vi.fn(),
  },
}));

describe("fetchWorkflowDefinition", () => {
  beforeEach(() => {
    vi.clearAllMocks();
    vi.resetModules();
  });

  it("fetches workflow definitions by UUID within the run's tenant", async () => {
    scopedQueryMock.mockResolvedValueOnce({
      workflow_id: "wf-1",
      tenant_id: "local",
      name: "ci-workflow",
      version: "1.0.0",
      initial_state: "START",
      context: {},
      states: {},
    });

    const { fetchWorkflowDefinition } =
      await import("./workflow-activities.js");
    const definition = await fetchWorkflowDefinition("wf-1", "local");

    expect(scopedQueryMock).toHaveBeenCalledWith("wf-1", "local");
    expect(queryMock).not.toHaveBeenCalled();
    expect(definition.workflow_id).toBe("wf-1");
  });

  // AEGIS ITEM-93: a Subworkflow naming another tenant's workflow by its id
  // loads nothing; the unscoped lookup is never consulted.
  it("refuses another tenant's workflow definition", async () => {
    scopedQueryMock.mockResolvedValueOnce(null);
    queryMock.mockResolvedValueOnce({
      workflow_id: "wf-b",
      tenant_id: "tenant-b",
      name: "tenant-b-workflow",
      version: "1.0.0",
      initial_state: "START",
      context: { secret: "x" },
      states: {},
    });

    const { fetchWorkflowDefinition } =
      await import("./workflow-activities.js");

    await expect(fetchWorkflowDefinition("wf-b", "tenant-a")).rejects.toThrow(
      "Workflow definition not found: wf-b",
    );
    expect(queryMock).not.toHaveBeenCalled();
  });
});
