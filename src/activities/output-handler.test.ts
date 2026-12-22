import { beforeEach, describe, expect, it, vi } from "vitest";

const invokeOutputHandlerMock = vi.hoisted(() => vi.fn());

vi.mock("../grpc/client.js", () => ({
  aegisRuntimeClient: {
    invokeOutputHandler: invokeOutputHandlerMock,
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

import { executeOutputHandlerActivity } from "./output-handler.js";

describe("executeOutputHandlerActivity", () => {
  beforeEach(() => {
    invokeOutputHandlerMock.mockReset();
  });

  it("calls invokeOutputHandler with the correct gRPC request fields", async () => {
    invokeOutputHandlerMock.mockResolvedValue({
      success: true,
      result: "webhook delivered",
      error: "",
    });

    await executeOutputHandlerActivity({
      executionId: "exec-1",
      tenantId: "tenant-abc",
      finalOutput: '{"status":"ok"}',
      handlerConfigJson: JSON.stringify({
        type: "webhook",
        url: "https://example.com/hook",
        required: true,
      }),
    });

    expect(invokeOutputHandlerMock).toHaveBeenCalledOnce();
    expect(invokeOutputHandlerMock).toHaveBeenCalledWith({
      execution_id: "exec-1",
      tenant_id: "tenant-abc",
      final_output: '{"status":"ok"}',
      handler_config_json: JSON.stringify({
        type: "webhook",
        url: "https://example.com/hook",
        required: true,
      }),
    });
  });

  it("names the workflow execution the handler belongs to", async () => {
    // Security audit 015 D: a ParallelAgents or ContainerRun state has no
    // agent execution, so the handler is attributed through its workflow.
    invokeOutputHandlerMock.mockResolvedValue({ success: true, result: "ok" });

    await executeOutputHandlerActivity({
      executionId: "",
      workflowExecutionId: "wf-exec-015",
      tenantId: "tenant-abc",
      finalOutput: "{}",
      handlerConfigJson: JSON.stringify({ type: "agent" }),
      intent: "",
    });

    expect(invokeOutputHandlerMock.mock.calls[0][0]).toMatchObject({
      execution_id: "",
      workflow_execution_id: "wf-exec-015",
    });
  });

  it("throws when the gRPC response indicates failure", async () => {
    invokeOutputHandlerMock.mockResolvedValue({
      success: false,
      result: "",
      error: "webhook returned 503",
    });

    await expect(
      executeOutputHandlerActivity({
        executionId: "exec-2",
        tenantId: "tenant-abc",
        finalOutput: "output",
        handlerConfigJson: JSON.stringify({
          type: "webhook",
          url: "https://example.com/hook",
          required: true,
        }),
      }),
    ).rejects.toThrow(
      "Output handler failed for execution exec-2: webhook returned 503",
    );
  });

  it("throws when the gRPC call itself rejects", async () => {
    invokeOutputHandlerMock.mockRejectedValue(new Error("grpc unavailable"));

    await expect(
      executeOutputHandlerActivity({
        executionId: "exec-3",
        tenantId: "tenant-abc",
        finalOutput: "output",
        handlerConfigJson: JSON.stringify({
          type: "agent",
          agent_id: "a1",
          required: false,
        }),
      }),
    ).rejects.toThrow("grpc unavailable");
  });

  it("a webhook handler leaves the state output unchanged: its reply is never the output", async () => {
    // AEGIS DEC-103 CLAUSE-857 (ADR-103 D2): a webhook records the response
    // status and leaves the output unchanged. The orchestrator answers a
    // webhook with an empty result, and an empty string is not null, so the
    // workflow replaced the state's output with "".
    for (const result of ["", "a body the endpoint sent"]) {
      invokeOutputHandlerMock.mockResolvedValue({
        success: true,
        result,
        error: "",
      });

      await expect(
        executeOutputHandlerActivity({
          executionId: "exec-5",
          workflowExecutionId: "wf-exec-5",
          tenantId: "tenant-abc",
          finalOutput: "the state's own output",
          handlerConfigJson: JSON.stringify({
            type: "webhook",
            url: "https://example.com/hook",
            required: true,
          }),
          intent: "",
        }),
      ).resolves.toBeNull();
    }
  });

  it("resolves without throwing on successful response", async () => {
    invokeOutputHandlerMock.mockResolvedValue({
      success: true,
      result: "agent output processed",
      error: "",
    });

    await expect(
      executeOutputHandlerActivity({
        executionId: "exec-4",
        tenantId: "tenant-xyz",
        finalOutput: "done",
        handlerConfigJson: JSON.stringify({
          type: "agent",
          agent_id: "a1",
          required: true,
        }),
      }),
    ).resolves.toBe("agent output processed");
  });
});
