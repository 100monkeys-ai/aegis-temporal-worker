import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import type { ExecuteContainerRunResponse } from "../types.js";

const {
  executeContainerRunMock,
  executeAgentMock,
  runRepositoryActionMock,
  runImageGenerateMock,
  runHostActionMock,
  runImageBuildMock,
  cancelMock,
  activityContext,
} = vi.hoisted(() => ({
  runHostActionMock: vi.fn(),
  runImageBuildMock: vi.fn(),
  executeContainerRunMock: vi.fn(),
  runRepositoryActionMock: vi.fn(),
  runImageGenerateMock: vi.fn(),
  executeAgentMock: vi.fn(),
  cancelMock: vi.fn(),
  /** The Temporal activity context the code under test sees; none outside an activity. */
  activityContext: { current: undefined as unknown },
}));

vi.mock("@temporalio/activity", async (importOriginal) => {
  const actual = await importOriginal<typeof import("@temporalio/activity")>();
  return {
    ...actual,
    Context: {
      current: () => {
        if (!activityContext.current) {
          throw new Error("Activity context not initialized");
        }
        return activityContext.current;
      },
    },
  };
});

vi.mock("../auth/token-manager.js", () => ({
  getServiceToken: vi.fn().mockResolvedValue("test-token"),
}));

const validateWithJudgesMock = vi.hoisted(() => vi.fn());

vi.mock("../grpc/client.js", () => ({
  cancelAgentExecution: cancelMock,
  aegisRuntimeClient: {
    executeContainerRun: executeContainerRunMock,
    executeAgent: executeAgentMock,
    runRepositoryAction: runRepositoryActionMock,
    runImageGenerate: runImageGenerateMock,
    runHostAction: runHostActionMock,
    runImageBuild: runImageBuildMock,
    executeSystemCommand: vi.fn(),
    validateWithJudges: validateWithJudgesMock,
    storeTrajectoryPattern: vi.fn(),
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

vi.mock("./workflow-activities.js", () => ({
  fetchWorkflowDefinition: vi.fn(),
}));

import { ApplicationFailure, CancelledFailure } from "@temporalio/activity";
import * as activitiesModule from "./index.js";
import { advertiseNodeTaskQueue } from "../placement.js";
import {
  executeAgentActivity,
  executeParallelAgentsActivity,
  executeParallelContainerRunActivity,
} from "./index.js";

function ok(
  exit_code: number,
  name = "step",
): ExecuteContainerRunResponse & { name?: string } {
  return {
    exit_code,
    stdout: `${name}-stdout`,
    stderr: `${name}-stderr`,
    duration_ms: 10,
    attempts: 1,
  };
}

describe("Temporal activities", () => {
  beforeEach(() => {
    executeContainerRunMock.mockReset();
    executeAgentMock.mockReset();
  });

  it("sends workflow execution lineage without parent execution semantics", async () => {
    executeAgentMock.mockResolvedValue([
      {
        event_type: "ExecutionCompleted",
        execution_id: "child-exec-1",
        timestamp: "2026-03-22T08:32:12.572760Z",
        final_output: "done",
        total_iterations: 1,
      },
    ]);

    const result = await executeAgentActivity({
      agentId: "123e4567-e89b-12d3-a456-426614174000",
      input: "plan",
      context: {},
      workflowExecutionId: "wf-exec-1",
    });

    expect(result).toMatchObject({
      status: "completed",
      output: "done",
      iterations: 1,
    });

    expect(executeAgentMock).toHaveBeenCalledWith(
      expect.objectContaining({
        agent_id: "123e4567-e89b-12d3-a456-426614174000",
        workflow_execution_id: "wf-exec-1",
      }),
      expect.anything(),
    );

    const request = executeAgentMock.mock.calls[0][0];
    expect(request.parent_execution_id).toBeUndefined();
  });

  it.each([
    ["a JSON object with score 0.9", JSON.stringify({ score: 0.9 }), 0.9],
    ["a JSON object with score 0", JSON.stringify({ score: 0 }), 0],
    ["a JSON object with score 1", JSON.stringify({ score: 1 }), 1],
    [
      "a fenced JSON object with score 0.3",
      "```json\n" + JSON.stringify({ score: 0.3, reasoning: "thin" }) + "\n```",
      0.3,
    ],
    ["text", "score: 0.9", undefined],
    [
      "an object without score",
      JSON.stringify({ quality_score: 0.9 }),
      undefined,
    ],
    ["a string score", JSON.stringify({ score: "0.9" }), undefined],
    ["a score above 1.0", JSON.stringify({ score: 1.5 }), undefined],
    ["a score below 0.0", JSON.stringify({ score: -0.1 }), undefined],
    ["a null score", JSON.stringify({ score: null }), undefined],
    ["an array", JSON.stringify([{ score: 0.9 }]), undefined],
  ])(
    "carries the agent's score when its final output is %s",
    async (_kind, finalOutput, expected) => {
      executeAgentMock.mockResolvedValue([
        {
          event_type: "ExecutionCompleted",
          execution_id: "child-exec-1",
          timestamp: "2026-10-02T06:30:00Z",
          final_output: finalOutput,
          total_iterations: 1,
        },
      ]);

      const result = await executeAgentActivity({
        agentId: "123e4567-e89b-12d3-a456-426614174000",
        input: "validate",
        context: {},
      });

      expect(result.status).toBe("completed");
      if (expected === undefined) {
        expect(result).not.toHaveProperty("score");
      } else {
        expect(result.score).toBe(expected);
      }
    },
  );

  it("returns completed result when the client synthesizes terminal completion from persisted state", async () => {
    executeAgentMock.mockResolvedValue([
      {
        event_type: "IterationCompleted",
        execution_id: "child-exec-2",
        timestamp: "2026-03-22T08:32:12.572760Z",
        iteration_number: 1,
        output: '{"deployed":true}',
      },
      {
        event_type: "ExecutionCompleted",
        execution_id: "child-exec-2",
        timestamp: "2026-03-22T08:32:22.572760Z",
        final_output: '{"deployed":true}',
        total_iterations: 1,
      },
    ]);

    const result = await executeAgentActivity({
      agentId: "123e4567-e89b-12d3-a456-426614174000",
      input: "register workflow",
      context: {},
      workflowExecutionId: "wf-exec-2",
    });

    expect(result).toEqual({
      status: "completed",
      output: { deployed: true },
      iterations: 1,
      execution_id: "child-exec-2",
    });
  });

  it("places each parallel step on its run's network under its own policy (AEGIS ADR-169 D8)", async () => {
    executeContainerRunMock.mockResolvedValue({
      exit_code: 0,
      stdout: "",
      stderr: "",
      duration_ms: 1,
      attempts: 1,
    });
    const npm = {
      egress: [{ preset: "npm", ports: [], paths: [] }],
      peers: [],
    };

    await executeParallelContainerRunActivity({
      execution_id: "wf-exec-7",
      state_name: "CI",
      completion: "all_succeed",
      steps: [
        {
          name: "install",
          image: "node:24",
          command: ["npm", "ci"],
          network: npm,
        },
        { name: "lint", image: "node:24", command: ["true"] },
      ],
    });

    const requests = executeContainerRunMock.mock.calls.map((c) => c[0]);
    expect(requests[0]).toMatchObject({
      workflow_execution_id: "wf-exec-7",
      network: npm,
    });
    expect(requests[1].workflow_execution_id).toBe("wf-exec-7");
    expect(requests[1].network).toBeUndefined();
  });

  it("sends each parallel step's run_as_user and read-only root (AEGIS ADR-087 D5, ITEM-7)", async () => {
    // Regression: executeParallelContainerRunActivity built each step's
    // request without run_as_user or read_only_root_filesystem, so a step
    // declaring them ran as the image's user on a writable root.
    executeContainerRunMock.mockResolvedValue(ok(0));

    await executeParallelContainerRunActivity({
      execution_id: "wf-exec-8",
      state_name: "CHECKS",
      completion: "all_succeed",
      steps: [
        {
          name: "sealed",
          image: "python:3.11-slim",
          command: ["python3", "/workspace/solution.py"],
          run_as_user: "65534:65534",
          read_only_root_filesystem: true,
        },
        { name: "plain", image: "alpine", command: ["true"] },
      ],
    });

    const requests = executeContainerRunMock.mock.calls.map((c) => c[0]);
    expect(requests[0]).toMatchObject({
      run_as_user: "65534:65534",
      read_only_root_filesystem: true,
    });
    expect(requests[1].run_as_user).toBeUndefined();
    expect(requests[1].read_only_root_filesystem).toBe(false);
  });

  it("returns failure result (no throw) for all_succeed when any step fails", async () => {
    executeContainerRunMock
      .mockResolvedValueOnce(ok(0, "unit"))
      .mockResolvedValueOnce(ok(2, "lint"));

    const result = await executeParallelContainerRunActivity({
      execution_id: "exec-1",
      state_name: "TEST",
      completion: "all_succeed",
      steps: [
        { name: "unit", image: "alpine", command: ["true"] },
        { name: "lint", image: "alpine", command: ["false"] },
      ],
    });

    expect(result.overall_success).toBe(false);
    expect(result.completion).toBe("all_succeed");
    expect(result.succeeded).toBe(1);
    expect(result.failed).toBe(1);
    expect(result.results).toHaveLength(2);
  });

  it("returns failure result (no throw) for any_succeed when all steps fail", async () => {
    executeContainerRunMock.mockResolvedValue(ok(3));

    const result = await executeParallelContainerRunActivity({
      execution_id: "exec-2",
      state_name: "TEST",
      completion: "any_succeed",
      steps: [
        { name: "unit", image: "alpine", command: ["false"] },
        { name: "lint", image: "alpine", command: ["false"] },
      ],
    });

    expect(result.overall_success).toBe(false);
    expect(result.completion).toBe("any_succeed");
    expect(result.succeeded).toBe(0);
    expect(result.failed).toBe(2);
  });

  it("returns success for best_effort even when all steps fail", async () => {
    executeContainerRunMock.mockResolvedValue(ok(1));

    const result = await executeParallelContainerRunActivity({
      execution_id: "exec-3",
      state_name: "TEST",
      completion: "best_effort",
      steps: [
        { name: "unit", image: "alpine", command: ["false"] },
        { name: "lint", image: "alpine", command: ["false"] },
      ],
    });

    expect(result.overall_success).toBe(true);
    expect(result.succeeded).toBe(0);
    expect(result.failed).toBe(2);
  });

  it("converts rejected step call into non-zero step result and preserves aggregation", async () => {
    executeContainerRunMock
      .mockResolvedValueOnce(ok(0, "unit"))
      .mockRejectedValueOnce(new Error("grpc unavailable"));

    const result = await executeParallelContainerRunActivity({
      execution_id: "exec-4",
      state_name: "TEST",
      completion: "all_succeed",
      steps: [
        { name: "unit", image: "alpine", command: ["true"] },
        { name: "lint", image: "alpine", command: ["false"] },
      ],
    });

    expect(result.overall_success).toBe(false);
    const lint = result.results.find((r) => r.name === "lint");
    expect(lint).toBeDefined();
    expect(lint?.exit_code).toBe(1);
    expect(lint?.stderr).toContain("grpc unavailable");
  });

  // Regression: ADR-100 D5 — tenantId must be an explicit typed param, not read from Blackboard
  it("threads explicit tenantId param into the gRPC tenant_id field", async () => {
    executeAgentMock.mockResolvedValue([
      {
        event_type: "ExecutionCompleted",
        execution_id: "child-exec-tenant",
        timestamp: "2026-04-06T00:00:00.000Z",
        final_output: "ok",
        total_iterations: 1,
      },
    ]);

    await executeAgentActivity({
      agentId: "123e4567-e89b-12d3-a456-426614174000",
      input: "task",
      context: {},
      tenantId: "tenant-abc",
    });

    const request = executeAgentMock.mock.calls[0][0];
    expect(request.tenant_id).toBe("tenant-abc");
  });

  // ADR-113: structured attachment refs must land on ExecuteAgentRequest.attachments
  it("forwards non-empty attachments onto the gRPC request", async () => {
    executeAgentMock.mockResolvedValue([
      {
        event_type: "ExecutionCompleted",
        execution_id: "child-exec-attachments",
        timestamp: "2026-04-26T00:00:00.000Z",
        final_output: "ok",
        total_iterations: 1,
      },
    ]);

    const attachments = [
      {
        volume_id: "chat-attachments",
        path: "uploads/2026-04/abc.pdf",
        name: "abc.pdf",
        mime_type: "application/pdf",
        size: 12345,
        sha256: "deadbeef",
      },
    ];

    await executeAgentActivity({
      agentId: "123e4567-e89b-12d3-a456-426614174000",
      input: "task",
      context: {},
      attachments,
    });

    const request = executeAgentMock.mock.calls[0][0];
    expect(request.attachments).toEqual(attachments);
  });

  it("omits attachments from the gRPC request when none are provided", async () => {
    executeAgentMock.mockResolvedValue([
      {
        event_type: "ExecutionCompleted",
        execution_id: "child-exec-no-attachments",
        timestamp: "2026-04-26T00:00:00.000Z",
        final_output: "ok",
        total_iterations: 1,
      },
    ]);

    await executeAgentActivity({
      agentId: "123e4567-e89b-12d3-a456-426614174000",
      input: "task",
      context: {},
    });

    const request = executeAgentMock.mock.calls[0][0];
    expect(request.attachments).toBeUndefined();
  });

  it("omits attachments from the gRPC request when an empty array is provided", async () => {
    executeAgentMock.mockResolvedValue([
      {
        event_type: "ExecutionCompleted",
        execution_id: "child-exec-empty-attachments",
        timestamp: "2026-04-26T00:00:00.000Z",
        final_output: "ok",
        total_iterations: 1,
      },
    ]);

    await executeAgentActivity({
      agentId: "123e4567-e89b-12d3-a456-426614174000",
      input: "task",
      context: {},
      attachments: [],
    });

    const request = executeAgentMock.mock.calls[0][0];
    expect(request.attachments).toBeUndefined();
  });

  it("does not read tenant_id from Blackboard context when tenantId param is provided", async () => {
    executeAgentMock.mockResolvedValue([
      {
        event_type: "ExecutionCompleted",
        execution_id: "child-exec-tenant-isolation",
        timestamp: "2026-04-06T00:00:00.000Z",
        final_output: "ok",
        total_iterations: 1,
      },
    ]);

    await executeAgentActivity({
      agentId: "123e4567-e89b-12d3-a456-426614174000",
      input: "task",
      context: { tenant_id: "blackboard-tenant" },
      tenantId: "explicit-tenant",
    });

    const request = executeAgentMock.mock.calls[0][0];
    // Must use the explicit param, not the opaque Blackboard value
    expect(request.tenant_id).toBe("explicit-tenant");
  });
});

// zaru ITEM-1681: a step the orchestrator refuses before any container (its
// run network full until near the state's timeout, among others) answers its
// sentence with FAILED_PRECONDITION; asked again, it would wait again and the
// state would fail with its own timeout instead of that sentence.
describe("executeContainerRunActivity", () => {
  beforeEach(() => {
    executeContainerRunMock.mockReset();
  });

  const step = {
    execution_id: "wf-exec-8",
    state_name: "TEST",
    name: "test",
    image: "rust:1",
    command: ["cargo", "test"],
  } as Parameters<typeof activitiesModule.executeContainerRunActivity>[0];

  const grpcError = (code: number, details: string) =>
    Object.assign(new Error(`${code}: ${details}`), { code, details });

  it.each([
    [
      9,
      "all 9 container addresses of run network aegis-run-1 on this node are taken by the run's other steps, and none came free within 3540s",
    ],
    [3, "the step's network: a rule names no host"],
  ])(
    "answers a refusal (code %i) once, with the orchestrator's sentence",
    async (code, sentence) => {
      executeContainerRunMock.mockRejectedValue(grpcError(code, sentence));

      const failure = await activitiesModule
        .executeContainerRunActivity(step)
        .then(
          () => undefined,
          (error: unknown) => error,
        );

      expect(failure).toBeInstanceOf(ApplicationFailure);
      expect(failure).toMatchObject({
        nonRetryable: true,
        type: "ContainerStepRefused",
        message: sentence,
      });
    },
  );

  // Temporal refuses an answer over 2 MiB, and escape characters weigh six
  // bytes each in it.
  it("answers no more than its run may take, and tells the step's end", async () => {
    executeContainerRunMock.mockResolvedValue({
      exit_code: 0,
      stdout: `${"\u001b".repeat(1024 * 1024)}\n97 passed\n`,
      stderr: "",
      duration_ms: 1,
      attempts: 1,
    });
    const weigh = (value: unknown) => Buffer.byteLength(JSON.stringify(value));

    const answer = await activitiesModule.executeContainerRunActivity(step);
    expect(weigh(answer)).toBeLessThan(2_097_152);
    expect(answer).toMatchObject({ exit_code: 0, attempts: 1 });
    expect(answer.stdout.endsWith("\n97 passed\n")).toBe(true);

    const small = await activitiesModule.executeContainerRunActivity({
      ...step,
      most_answered: 50_000,
    });
    expect(weigh(small)).toBeLessThanOrEqual(50_000);
    // The orchestrator is not asked for it.
    expect(executeContainerRunMock.mock.calls.at(-1)?.[0]).toEqual(step);
  });

  it("answers no more for parallel steps, all of them together", async () => {
    executeContainerRunMock.mockImplementation(async ({ name }) => ({
      exit_code: 0,
      stdout: `${name.repeat(262_000)}\n${name} passed\n`,
      stderr: `${name.repeat(262_000)}\n`,
      duration_ms: 1,
    }));
    const answer = await activitiesModule.executeParallelContainerRunActivity({
      execution_id: "wf-exec-8",
      state_name: "TEST",
      steps: [..."abcdef"].map((name) => ({
        name,
        image: "rust:1",
        command: ["true"],
      })),
      completion: "all_succeed",
    });
    expect(Buffer.byteLength(JSON.stringify(answer))).toBeLessThan(2_097_152);
    expect(answer.succeeded).toBe(6);
    for (const { name, stdout } of answer.results) {
      expect(stdout.endsWith(`\n${name} passed\n`)).toBe(true);
    }
  });

  // zaru ITEM-1946: a core that restarted knows the step sent again from
  // another by the call it is for, which each try of one activity names.
  it("names the call the step is for, the same on every try", async () => {
    executeContainerRunMock.mockResolvedValue({ exit_code: 0 });
    try {
      for (const attempt of [1, 2]) {
        activityContext.current = {
          info: {
            activityId: "7",
            attempt,
            workflowExecution: { workflowId: "wf-exec-8", runId: "run-1" },
          },
        };
        await activitiesModule.executeContainerRunActivity(step);
      }
    } finally {
      activityContext.current = undefined;
    }
    await activitiesModule.executeContainerRunActivity(step);

    expect(executeContainerRunMock.mock.calls.map((c) => c[1])).toEqual([
      "run-1/7",
      "run-1/7",
      undefined,
    ]);
  });

  // aegis-architecture ITEM-565: Temporal tells a running activity of a
  // cancellation only in the answer to a heartbeat, and the core removes a
  // step's container when the step's call is dropped.
  it.each(["one step", "parallel steps"])(
    "beats while it runs, and a cancelled run ends its call (%s)",
    async (kind) => {
      vi.useFakeTimers();
      const controller = new AbortController();
      const heartbeat = vi.fn();
      activityContext.current = {
        info: {},
        heartbeat,
        cancellationSignal: controller.signal,
      };
      // As the client does it: the call goes on until its signal ends it.
      executeContainerRunMock.mockImplementation(
        (_request: unknown, _call: unknown, signal?: AbortSignal) =>
          new Promise((_resolve, reject) => {
            signal?.addEventListener("abort", () =>
              reject(grpcError(1, "Cancelled on client")),
            );
          }),
      );
      try {
        let ended: unknown;
        const running =
          kind === "one step"
            ? activitiesModule.executeContainerRunActivity(step)
            : activitiesModule.executeParallelContainerRunActivity({
                execution_id: "wf-exec-8",
                state_name: "TEST",
                steps: ["a", "b"].map((name) => ({
                  name,
                  image: "rust:1",
                  command: ["true"],
                })),
                completion: "best_effort",
              });
        void running.then(
          () => (ended = "answered"),
          (error: unknown) => (ended = error),
        );
        await vi.advanceTimersByTimeAsync(30_000);
        expect(heartbeat.mock.calls.length).toBeGreaterThanOrEqual(2);
        expect(ended).toBeUndefined();

        controller.abort(new CancelledFailure("CANCELLED"));
        await vi.advanceTimersByTimeAsync(0);
        expect(ended).toBeInstanceOf(CancelledFailure);

        const beats = heartbeat.mock.calls.length;
        await vi.advanceTimersByTimeAsync(60_000);
        expect(heartbeat.mock.calls.length).toBe(beats);
      } finally {
        activityContext.current = undefined;
        vi.useRealTimers();
      }
    },
  );

  // AEGIS ADR-050 E6 and E17: how many steps run at once, and whether the
  // first failure ends the others.
  describe("for parallel steps that take turns", () => {
    type Params = Parameters<
      typeof activitiesModule.executeParallelContainerRunActivity
    >[0];
    const run = (extra: Partial<Params>) =>
      activitiesModule.executeParallelContainerRunActivity({
        execution_id: "wf-exec-8",
        state_name: "TEST",
        steps: ["a", "b", "c"].map((name) => ({
          name,
          image: "rust:1",
          command: ["true"],
        })),
        completion: "all_succeed",
        ...extra,
      });
    const started = () =>
      executeContainerRunMock.mock.calls.map((c) => c[0].name);
    /** A call that goes on until its signal ends it, as the client does it. */
    const untilAborted = (signal?: AbortSignal) =>
      new Promise<never>((_resolve, reject) => {
        signal?.addEventListener("abort", () =>
          reject(grpcError(1, "Cancelled on client")),
        );
      });

    it.each([
      [1, 1],
      [2, 2],
      [7, 3],
      [undefined, 3],
    ])(
      "runs three steps with max_parallel %s, %i at once, in their order",
      async (max_parallel, expected) => {
        let running = 0;
        let most = 0;
        executeContainerRunMock.mockImplementation(async () => {
          running += 1;
          most = Math.max(most, running);
          await new Promise((resolve) => setTimeout(resolve, 1));
          running -= 1;
          return ok(0);
        });

        const answer = await run({ max_parallel });

        expect(most).toBe(expected);
        expect(started()).toEqual(["a", "b", "c"]);
        expect(answer.results.map((r) => r.name)).toEqual(["a", "b", "c"]);
        expect(answer).toMatchObject({ overall_success: true, succeeded: 3 });
      },
    );

    it.each([
      ["exits non-zero", async () => ok(2), 2],
      [
        "has no answer",
        async () => {
          throw grpcError(13, "Docker error: gone");
        },
        1,
      ],
    ])(
      "ends the others when one %s and cancel_on_failure is set",
      async (_case, fails, exit_code) => {
        executeContainerRunMock.mockImplementation(
          ({ name }: { name: string }, _call: unknown, signal?: AbortSignal) =>
            name === "a" ? fails() : untilAborted(signal),
        );

        const answer = await run({ max_parallel: 2, cancel_on_failure: true });

        // "b" was running and "c" had not started.
        expect(started()).toEqual(["a", "b"]);
        expect(answer).toMatchObject({
          overall_success: false,
          succeeded: 0,
          failed: 3,
        });
        const [a, b, c] = answer.results;
        expect(a.exit_code).toBe(exit_code);
        for (const cancelled of [b, c]) {
          expect(cancelled.exit_code).toBe(1);
          expect(cancelled.stderr).toContain("step 'a' failed first");
        }
      },
    );

    it("keeps what a step answered before another one failed", async () => {
      executeContainerRunMock.mockImplementation(
        async ({ name }: { name: string }) => ok(name === "b" ? 2 : 0, name),
      );

      const answer = await run({ max_parallel: 1, cancel_on_failure: true });

      expect(started()).toEqual(["a", "b"]);
      expect(answer).toMatchObject({ succeeded: 1, failed: 2 });
      expect(answer.results[0]).toMatchObject({
        exit_code: 0,
        stdout: "a-stdout",
      });
    });

    it.each([1, undefined])(
      "runs every step after a failure without cancel_on_failure (max_parallel %s)",
      async (max_parallel) => {
        executeContainerRunMock.mockImplementation(
          async ({ name }: { name: string }) => ok(name === "a" ? 2 : 0, name),
        );

        const answer = await run({ max_parallel });

        expect(started()).toEqual(["a", "b", "c"]);
        expect(answer).toMatchObject({
          overall_success: false,
          succeeded: 2,
          failed: 1,
        });
      },
    );

    it.each([true, undefined])(
      "starts no waiting step of a cancelled run (cancel_on_failure %s)",
      async (cancel_on_failure) => {
        const controller = new AbortController();
        activityContext.current = {
          info: {},
          heartbeat: vi.fn(),
          cancellationSignal: controller.signal,
        };
        executeContainerRunMock.mockImplementation(
          (_request: unknown, _call: unknown, signal?: AbortSignal) =>
            untilAborted(signal),
        );
        try {
          const ended = run({ max_parallel: 1, cancel_on_failure }).catch(
            (error: unknown) => error,
          );
          controller.abort(new CancelledFailure("CANCELLED"));

          expect(await ended).toBeInstanceOf(CancelledFailure);
          expect(started()).toEqual(["a"]);
        } finally {
          activityContext.current = undefined;
        }
      },
    );
  });

  // zaru ITEM-823: a state may last longer than its bound for its steps'
  // cache and artifacts. Its steps may not: without this, a step that ran
  // into its limit would be tried again in that time.
  describe("with an end of the step's own time", () => {
    const NOW = 1_800_000_000_000;
    const timedOut = grpcError(4, "Container step timed out after 600s");

    beforeEach(() => {
      vi.useFakeTimers();
      vi.setSystemTime(NOW);
    });
    afterEach(() => {
      vi.useRealTimers();
    });

    const parallel = (own_time_ends_at: number) =>
      activitiesModule.executeParallelContainerRunActivity({
        execution_id: "wf-exec-8",
        state_name: "TEST",
        steps: ["a", "b"].map((name) => ({
          name,
          image: "rust:1",
          command: ["true"],
          resources: { timeout: "600s" },
        })),
        completion: "best_effort",
        own_time_ends_at,
      });

    it.each([
      ["what is left of it", "600s", "300s"],
      ["its own shorter limit", "60s", "60s"],
    ])("gives a try %s", async (_case, timeout, sent) => {
      executeContainerRunMock.mockResolvedValue({ exit_code: 0 });

      await activitiesModule.executeContainerRunActivity({
        ...step,
        resources: { memory: "1Gi", timeout },
        own_time_ends_at: NOW + 300_000,
      });

      expect(executeContainerRunMock.mock.calls[0][0]).toEqual({
        ...step,
        resources: { memory: "1Gi", timeout: sent },
        max_attempts: 1,
      });
      // The end itself goes beside the request.
      expect(executeContainerRunMock.mock.calls[0][3]).toBe(NOW + 300_000);
    });

    it("makes a step's tries itself, and none after it", async () => {
      executeContainerRunMock.mockResolvedValue({ exit_code: 0 });
      executeContainerRunMock.mockImplementationOnce(async () => {
        vi.setSystemTime(NOW + 600_000);
        throw timedOut;
      });

      await expect(
        activitiesModule.executeContainerRunActivity({
          ...step,
          max_attempts: 3,
          own_time_ends_at: NOW + 600_000,
        }),
      ).rejects.toMatchObject({
        nonRetryable: true,
        type: "ContainerStepOutOfTime",
      });

      expect(executeContainerRunMock).toHaveBeenCalledTimes(1);
      expect(executeContainerRunMock.mock.calls[0][0].max_attempts).toBe(1);
    });

    it("gives the next try what is left, and counts it", async () => {
      executeContainerRunMock.mockResolvedValue({ exit_code: 0, attempts: 1 });
      executeContainerRunMock.mockImplementationOnce(async () => {
        vi.setSystemTime(NOW + 100_000);
        throw grpcError(13, "Docker error: gone");
      });

      const running = activitiesModule.executeContainerRunActivity({
        ...step,
        resources: { timeout: "600s" },
        max_attempts: 3,
        own_time_ends_at: NOW + 600_000,
      });
      await vi.advanceTimersByTimeAsync(1_000);

      expect(await running).toMatchObject({ exit_code: 0, attempts: 2 });
      expect(
        executeContainerRunMock.mock.calls.map((c) => c[0].resources.timeout),
      ).toEqual(["600s", "499s"]);
    });

    it("makes as many tries as the step may have", async () => {
      executeContainerRunMock.mockRejectedValue(timedOut);

      const failed = activitiesModule
        .executeContainerRunActivity({
          ...step,
          max_attempts: 3,
          own_time_ends_at: NOW + 600_000,
        })
        .catch((error: unknown) => error);
      await vi.advanceTimersByTimeAsync(3_000);

      expect(await failed).toBe(timedOut);
      expect(executeContainerRunMock).toHaveBeenCalledTimes(3);
    });

    it("starts no try when it ends while the step waits for one", async () => {
      executeContainerRunMock.mockImplementation(async () => {
        vi.setSystemTime(NOW + 599_500);
        throw grpcError(13, "Docker error: gone");
      });

      const failed = activitiesModule
        .executeContainerRunActivity({
          ...step,
          max_attempts: 3,
          own_time_ends_at: NOW + 600_000,
        })
        .catch((error: unknown) => error);
      await vi.advanceTimersByTimeAsync(1_000);

      expect(await failed).toMatchObject({ type: "ContainerStepOutOfTime" });
      expect(executeContainerRunMock).toHaveBeenCalledTimes(1);
    });

    it("ends a step cancelled while it waits for its next try", async () => {
      const controller = new AbortController();
      activityContext.current = {
        info: {},
        heartbeat: vi.fn(),
        cancellationSignal: controller.signal,
      };
      executeContainerRunMock.mockRejectedValue(
        grpcError(13, "Docker error: gone"),
      );
      try {
        const failed = activitiesModule
          .executeContainerRunActivity({
            ...step,
            max_attempts: 3,
            own_time_ends_at: NOW + 600_000,
          })
          .catch((error: unknown) => error);
        await vi.advanceTimersByTimeAsync(500);
        controller.abort(new CancelledFailure("CANCELLED"));

        expect(await failed).toBeInstanceOf(CancelledFailure);
        expect(executeContainerRunMock).toHaveBeenCalledTimes(1);
      } finally {
        activityContext.current = undefined;
      }
    });

    it("asks a refused step once, whatever tries it may have", async () => {
      executeContainerRunMock.mockRejectedValue(
        grpcError(9, "no address came free"),
      );

      await expect(
        activitiesModule.executeContainerRunActivity({
          ...step,
          max_attempts: 3,
          own_time_ends_at: NOW + 600_000,
        }),
      ).rejects.toMatchObject({ type: "ContainerStepRefused" });
      expect(executeContainerRunMock).toHaveBeenCalledTimes(1);
    });

    // The step ended in time; its cache and artifacts were read out after.
    it("takes the answer of a step that comes after it", async () => {
      executeContainerRunMock.mockImplementation(async () => {
        vi.setSystemTime(NOW + 700_000);
        return { exit_code: 0 };
      });

      const answer = await activitiesModule.executeContainerRunActivity({
        ...step,
        max_attempts: 3,
        own_time_ends_at: NOW + 600_000,
      });

      expect(answer.exit_code).toBe(0);
    });

    it("gives each of the parallel steps what is left of it", async () => {
      executeContainerRunMock.mockResolvedValue({ exit_code: 0 });

      await parallel(NOW + 300_000);

      expect(
        executeContainerRunMock.mock.calls.map((c) => c[0].resources.timeout),
      ).toEqual(["300s", "300s"]);
      expect(executeContainerRunMock.mock.calls.map((c) => c[3])).toEqual([
        NOW + 300_000,
        NOW + 300_000,
      ]);
    });

    it("does not try a step again that failed after it", async () => {
      executeContainerRunMock.mockImplementation(async () => {
        vi.setSystemTime(NOW + 600_000);
        throw timedOut;
      });

      await expect(
        activitiesModule.executeContainerRunActivity({
          ...step,
          own_time_ends_at: NOW + 600_000,
        }),
      ).rejects.toMatchObject({
        nonRetryable: true,
        type: "ContainerStepOutOfTime",
        message: "Container step timed out after 600s",
      });
    });

    it("starts no step after it", async () => {
      const late = {
        nonRetryable: true,
        type: "ContainerStepOutOfTime",
      };
      await expect(
        activitiesModule.executeContainerRunActivity({
          ...step,
          own_time_ends_at: NOW,
        }),
      ).rejects.toMatchObject(late);
      await expect(parallel(NOW)).rejects.toMatchObject(late);
      expect(executeContainerRunMock).not.toHaveBeenCalled();
    });

    it("starts no step after it that waited for its turn", async () => {
      executeContainerRunMock.mockImplementation(async () => {
        vi.setSystemTime(NOW + 600_000);
        return { exit_code: 0 };
      });

      await expect(
        activitiesModule.executeParallelContainerRunActivity({
          execution_id: "wf-exec-8",
          state_name: "TEST",
          steps: ["a", "b"].map((name) => ({
            name,
            image: "rust:1",
            command: ["true"],
          })),
          completion: "all_succeed",
          max_parallel: 1,
          own_time_ends_at: NOW + 600_000,
        }),
      ).rejects.toMatchObject({
        nonRetryable: true,
        type: "ContainerStepOutOfTime",
      });
      expect(executeContainerRunMock).toHaveBeenCalledTimes(1);
    });

    it("leaves a failure before it to the activity's retries", async () => {
      executeContainerRunMock.mockRejectedValue(timedOut);

      await expect(
        activitiesModule.executeContainerRunActivity({
          ...step,
          own_time_ends_at: NOW + 1_000,
        }),
      ).rejects.toBe(timedOut);
    });

    it("answers a refusal after it with the orchestrator's sentence", async () => {
      executeContainerRunMock.mockImplementation(async () => {
        vi.setSystemTime(NOW + 600_000);
        throw grpcError(9, "no address came free");
      });

      await expect(
        activitiesModule.executeContainerRunActivity({
          ...step,
          own_time_ends_at: NOW + 600_000,
        }),
      ).rejects.toMatchObject({
        type: "ContainerStepRefused",
        message: "no address came free",
      });
    });

    it("fails parallel steps when one failed after it, whatever they complete on", async () => {
      executeContainerRunMock.mockImplementation(async ({ name }) => {
        if (name === "a") return { exit_code: 0, stdout: "", stderr: "" };
        vi.setSystemTime(NOW + 600_000);
        throw timedOut;
      });

      await expect(parallel(NOW + 600_000)).rejects.toMatchObject({
        nonRetryable: true,
        type: "ContainerStepOutOfTime",
      });
    });

    it("fails parallel steps when one is refused after it", async () => {
      executeContainerRunMock.mockImplementation(async ({ name }) => {
        if (name === "a") return { exit_code: 0, stdout: "", stderr: "" };
        vi.setSystemTime(NOW + 600_000);
        throw grpcError(9, "no address came free");
      });

      await expect(parallel(NOW + 600_000)).rejects.toMatchObject({
        nonRetryable: true,
        type: "ContainerStepRefused",
        message: "no address came free",
      });
    });

    it("answers a parallel step that failed before it as before", async () => {
      executeContainerRunMock.mockImplementation(async ({ name }) => {
        if (name === "b") throw timedOut;
        return { exit_code: 0, stdout: "", stderr: "" };
      });

      const answer = await parallel(NOW + 600_000);

      expect(answer).toMatchObject({ succeeded: 1, failed: 1 });
    });
  });

  it("leaves a transport error to the activity's retries", async () => {
    const unavailable = grpcError(14, "connection refused");
    executeContainerRunMock.mockRejectedValue(unavailable);

    await expect(
      activitiesModule.executeContainerRunActivity(step),
    ).rejects.toBe(unavailable);
  });
});

describe("ParallelAgents consensus without judges_for_parallel", () => {
  const AGENT_A = "123e4567-e89b-12d3-a456-426614174001";
  const AGENT_B = "123e4567-e89b-12d3-a456-426614174002";

  beforeEach(() => {
    executeAgentMock.mockReset();
  });

  function completedWith(final_output: string) {
    return [
      {
        event_type: "ExecutionCompleted",
        execution_id: "child",
        timestamp: "2026-10-02T01:43:43Z",
        final_output,
        total_iterations: 1,
      },
    ];
  }

  function run(strategy = "weighted_average", threshold = 0.8) {
    return executeParallelAgentsActivity({
      agents: [
        { agent: AGENT_A, input: "{}", weight: 1.0 },
        { agent: AGENT_B, input: "{}", weight: 1.0 },
      ],
      consensus: { strategy, threshold },
    });
  }

  it("combines two agents' verdicts 0.93 and 0.95 into their weighted average", async () => {
    executeAgentMock
      .mockResolvedValueOnce(
        completedWith(
          '```json\n{"score": 0.93, "confidence": 0.9, "reasoning": "meets the rubric"}\n```',
        ),
      )
      .mockResolvedValueOnce(
        completedWith(
          '{"score": 0.95, "confidence": 0.9, "reasoning": "good"}',
        ),
      );

    const result = await run();

    expect(result.consensus.score).toBeCloseTo(0.94, 10);
    // The orchestrator's weighted_average: 0.7 x agreement + 0.3 x mean confidence.
    expect(result.consensus.confidence).toBeCloseTo(
      0.7 * (1 - 0.0001 / 0.25) + 0.3 * 0.9,
      10,
    );
    expect(result.consensus.strategy).toBe("weighted_average");
    expect(result.consensus.metadata.individual_results).toEqual([
      {
        agent: AGENT_A,
        score: 0.93,
        confidence: 0.9,
        reasoning: "meets the rubric",
      },
      { agent: AGENT_B, score: 0.95, confidence: 0.9, reasoning: "good" },
    ]);
    expect(result.consensus.metadata.reasoning).not.toContain(
      "No judge agents configured",
    );
  });

  it.each([
    ["majority_vote", 1.0],
    ["unanimous", 0.94],
    ["best_of_n", 0.94],
  ])("combines the verdicts by %s", async (strategy, expected) => {
    executeAgentMock
      .mockResolvedValueOnce(
        completedWith('{"score": 0.93, "confidence": 0.9}'),
      )
      .mockResolvedValueOnce(
        completedWith('{"score": 0.95, "confidence": 0.9}'),
      );

    const result = await run(strategy, 0.8);

    expect(result.consensus.score).toBeCloseTo(expected, 10);
    expect(result.consensus.strategy).toBe(strategy);
  });

  it("reads the first fenced block, without its language and the space around it", async () => {
    executeAgentMock
      .mockResolvedValueOnce(
        completedWith(
          'My verdict:\n```json \n\n  {"score": 0.93, "confidence": 0.9}\n```\nand:\n```\n{"score": 0.1}\n```',
        ),
      )
      .mockResolvedValueOnce(
        completedWith('```{"score": 0.95, "confidence": 0.9}```'),
      );

    const result = await run();

    expect(
      result.consensus.metadata.individual_results.map(
        (r: { score: number }) => r.score,
      ),
    ).toEqual([0.93, 0.95]);
  });

  it("reads no verdict from a fenced block that is not closed", async () => {
    executeAgentMock
      .mockResolvedValueOnce(
        completedWith('```json\n{"score": 0.93, "confidence": 0.9}'),
      )
      .mockResolvedValueOnce(
        completedWith('{"score": 0.95, "confidence": 0.9}'),
      );

    const result = await run();

    expect(result.consensus.metadata.agents_without_verdict).toEqual([AGENT_A]);
    expect(result.consensus.score).toBeCloseTo(0.95, 10);
  });

  it("reads a verdict from an answer of at most 1,000,000 characters", async () => {
    const verdict = '{"score": 0.95, "confidence": 0.9}';
    executeAgentMock
      .mockResolvedValueOnce(completedWith(verdict.padEnd(1_000_001)))
      .mockResolvedValueOnce(completedWith(verdict.padEnd(1_000_000)));

    const result = await run();

    expect(result.consensus.metadata.agents_without_verdict).toEqual([AGENT_A]);
    expect(result.consensus.score).toBeCloseTo(0.95, 10);
  });

  it("says there is no score to combine when no agent returns a verdict", async () => {
    executeAgentMock
      .mockResolvedValueOnce(completedWith("The code looks fine to me."))
      .mockResolvedValueOnce(completedWith('{"verdict": "pass"}'));

    const result = await run();

    expect(result.consensus.score).toBeUndefined();
    expect(result.consensus.confidence).toBeUndefined();
    expect(result.consensus.metadata.individual_results).toEqual([]);
    expect(result.consensus.metadata.agents_without_verdict).toEqual([
      AGENT_A,
      AGENT_B,
    ]);
    expect(result.consensus.metadata.reasoning).toBe(
      "No judge agents are configured for this ParallelAgents state and none of its agents returned a verdict (a JSON object with a score from 0.0 to 1.0): there is no score to combine.",
    );
  });
});

describe("a ParallelAgents panel runs each agent to its own limit, heartbeating", () => {
  const AGENT_A = "123e4567-e89b-12d3-a456-426614174011";
  const AGENT_B = "123e4567-e89b-12d3-a456-426614174012";

  beforeEach(() => {
    executeAgentMock.mockReset();
    validateWithJudgesMock.mockReset();
    activityContext.current = undefined;
  });

  function completed(score: number) {
    return [
      {
        event_type: "ExecutionCompleted",
        execution_id: "child",
        timestamp: "2026-10-13T20:01:53Z",
        final_output: `{"score": ${score}, "confidence": 0.9}`,
        total_iterations: 1,
      },
    ];
  }

  it("parallel agents pass the workflow execution id on every agent run and to the judges", async () => {
    // Security audit 015 B and C: without it each agent is a root run with no
    // person, and the judges' parent is a random id.
    executeAgentMock
      .mockResolvedValueOnce(completed(1.0))
      .mockResolvedValueOnce(completed(0.99));
    validateWithJudgesMock.mockResolvedValueOnce({
      score: 0.9,
      confidence: 0.9,
      binary_valid: true,
      reasoning: "",
      individual_results: [],
    });

    await executeParallelAgentsActivity({
      agents: [
        { agent: AGENT_A, input: "{}", weight: 1.0, timeoutSeconds: 900 },
        { agent: AGENT_B, input: "{}", weight: 1.0, timeoutSeconds: 900 },
      ],
      judges: [{ agent_id: AGENT_A }],
      consensus: { strategy: "weighted_average", threshold: 0.8 },
      workflowExecutionId: "wf-exec-015",
    });

    expect(
      executeAgentMock.mock.calls.map((call) => call[0].workflow_execution_id),
    ).toEqual(["wf-exec-015", "wf-exec-015"]);
    expect(validateWithJudgesMock).toHaveBeenCalledOnce();
    expect(
      JSON.parse(validateWithJudgesMock.mock.calls[0][0].context_json),
    ).toMatchObject({ execution_id: "wf-exec-015" });
  });

  it("asks for the panel's verdict in the run's tenant", async () => {
    executeAgentMock
      .mockResolvedValueOnce(completed(1.0))
      .mockResolvedValueOnce(completed(0.99));
    validateWithJudgesMock.mockResolvedValueOnce({
      score: 0.9,
      confidence: 0.9,
      binary_valid: true,
      reasoning: "",
      individual_results: [],
    });

    await executeParallelAgentsActivity({
      agents: [
        { agent: AGENT_A, input: "{}", weight: 1.0, timeoutSeconds: 900 },
        { agent: AGENT_B, input: "{}", weight: 1.0, timeoutSeconds: 900 },
      ],
      judges: [{ agent_id: "my-judge" }],
      consensus: { strategy: "weighted_average", threshold: 0.8 },
      workflowExecutionId: "wf-exec-015",
      tenantId: "tenant-a",
    });

    expect(validateWithJudgesMock).toHaveBeenCalledOnce();
    expect(validateWithJudgesMock.mock.calls[0][1]).toBe("tenant-a");
  });

  it("tells the panel's judges what each of its agents was asked", async () => {
    executeAgentMock
      .mockResolvedValueOnce(completed(1.0))
      .mockResolvedValueOnce(completed(0.99));
    validateWithJudgesMock.mockResolvedValueOnce({
      score: 0.9,
      confidence: 0.9,
      binary_valid: true,
      reasoning: "",
      individual_results: [],
    });

    await executeParallelAgentsActivity({
      agents: [
        { agent: AGENT_A, input: "Review the diff.", timeoutSeconds: 900 },
        { agent: AGENT_B, input: "Audit the diff.", timeoutSeconds: 900 },
      ],
      judges: [{ agent_id: "my-judge" }],
      consensus: { strategy: "weighted_average", threshold: 0.8 },
      workflowExecutionId: "wf-exec-689",
    });

    expect(validateWithJudgesMock).toHaveBeenCalledOnce();
    expect(validateWithJudgesMock.mock.calls[0][0].task).toBe(
      `[${AGENT_A}]:\nReview the diff.\n\n---\n\n[${AGENT_B}]:\nAudit the diff.`,
    );
  });

  it("asks the orchestrator to run each agent with its own timeout_seconds", async () => {
    executeAgentMock
      .mockResolvedValueOnce(completed(1.0))
      .mockResolvedValueOnce(completed(0.99));

    await executeParallelAgentsActivity({
      agents: [
        { agent: AGENT_A, input: "{}", weight: 1.0, timeoutSeconds: 900 },
        { agent: AGENT_B, input: "{}", weight: 2.0, timeoutSeconds: 1200 },
      ],
      consensus: { strategy: "weighted_average", threshold: 0.95 },
    });

    const sent = executeAgentMock.mock.calls.map((call) => [
      call[0].agent_id,
      call[0].timeout_seconds,
    ]);
    expect(sent).toEqual([
      [AGENT_A, 900],
      [AGENT_B, 1200],
    ]);
  });

  it("heartbeats while the panel runs and stops once it ends", async () => {
    vi.useFakeTimers();
    try {
      const heartbeat = vi.fn();
      activityContext.current = {
        info: { heartbeatDetails: undefined, startToCloseTimeoutMs: 960_000 },
        heartbeat,
        cancellationSignal: new AbortController().signal,
      };
      let finish: (events: unknown) => void = () => {};
      executeAgentMock
        .mockReturnValueOnce(
          new Promise((resolve) => {
            finish = resolve;
          }),
        )
        .mockResolvedValueOnce(completed(0.99));

      const panel = executeParallelAgentsActivity({
        agents: [
          { agent: AGENT_A, input: "{}", weight: 1.0, timeoutSeconds: 900 },
          { agent: AGENT_B, input: "{}", weight: 2.0, timeoutSeconds: 900 },
        ],
        consensus: { strategy: "weighted_average", threshold: 0.95 },
      });

      await vi.advanceTimersByTimeAsync(
        3 * activitiesModule.AGENT_RUN_HEARTBEAT_INTERVAL_MS,
      );
      expect(heartbeat.mock.calls.length).toBeGreaterThanOrEqual(3);

      finish(completed(1.0));
      await panel;
      const beatsAtEnd = heartbeat.mock.calls.length;
      await vi.advanceTimersByTimeAsync(
        3 * activitiesModule.AGENT_RUN_HEARTBEAT_INTERVAL_MS,
      );
      expect(heartbeat.mock.calls.length).toBe(beatsAtEnd);
    } finally {
      vi.useRealTimers();
      activityContext.current = undefined;
    }
  });
});

describe("an agent run starts once per step", () => {
  const AGENT = "123e4567-e89b-12d3-a456-426614174000";
  const fetchMock = vi.fn();
  let controller: AbortController;
  let heartbeat: ReturnType<typeof vi.fn>;

  function inActivity(heartbeatDetails?: unknown) {
    controller = new AbortController();
    heartbeat = vi.fn();
    activityContext.current = {
      // An Agent state's activity for a 1,800 s run: its limit plus 60 s.
      info: { heartbeatDetails, startToCloseTimeoutMs: 1_860_000 },
      heartbeat,
      cancellationSignal: controller.signal,
    };
  }

  beforeEach(() => {
    executeAgentMock.mockReset();
    cancelMock.mockReset();
    cancelMock.mockResolvedValue(undefined);
    activityContext.current = undefined;
    fetchMock.mockReset();
    vi.stubGlobal("fetch", fetchMock);
    process.env.AEGIS_ORCHESTRATOR_URL = "http://orchestrator.test";
  });

  type Hooks = {
    onRunBegun?: () => void;
    onRunId?: (id: string) => void;
    signal?: AbortSignal;
  };

  /** The orchestrator's answer to the status read of run-1. */
  function persistedStatus(status: string) {
    fetchMock.mockResolvedValue({
      ok: true,
      status: 200,
      json: async () => ({
        id: "run-1",
        agent_id: AGENT,
        status,
        tenant_id: "tenant-a",
      }),
    });
  }

  it("re-attaches to the run an earlier attempt began and answers its persisted completed result, starting and cancelling nothing", async () => {
    inActivity({ run_begun: true, execution_id: "run-1" });
    persistedStatus("Completed");

    const result = await executeAgentActivity({
      agentId: AGENT,
      input: "task",
      context: {},
      tenantId: "tenant-a",
    });

    expect(executeAgentMock).not.toHaveBeenCalled();
    expect(cancelMock).not.toHaveBeenCalled();
    expect(fetchMock).toHaveBeenCalledWith(
      "http://orchestrator.test/v1/executions/run-1",
      {
        headers: {
          Authorization: "Bearer test-token",
          "X-Tenant-Id": "tenant-a",
        },
      },
    );
    expect(result).toMatchObject({
      status: "completed",
      execution_id: "run-1",
    });
    // It keeps the run in its own heartbeat details, so that a later attempt
    // re-attaches too.
    expect(heartbeat).toHaveBeenCalledWith({
      run_begun: true,
      execution_id: "run-1",
    });
  });

  /** A stream that says the run began, then ends with this gRPC error. */
  function begunThenEndsWith(code: number, details: string) {
    const ended = Object.assign(new Error(details), { code, details });
    executeAgentMock.mockImplementationOnce(
      (_request: unknown, hooks: Hooks) => {
        hooks.onRunBegun?.();
        return Promise.reject(ended);
      },
    );
    return ended;
  }

  it("lets a start the orchestrator put off be tried again, since no run was made", async () => {
    inActivity();
    const putOff = begunThenEndsWith(
      10,
      "This could not be started just now. Try again in a moment.",
    );

    await expect(
      executeAgentActivity({ agentId: AGENT, input: "task", context: {} }),
    ).rejects.toBe(putOff);
    expect(cancelMock).not.toHaveBeenCalled();
  });

  it("does not try again when the connection is lost after the run began", async () => {
    inActivity();
    begunThenEndsWith(14, "Connection dropped");

    await expect(
      executeAgentActivity({ agentId: AGENT, input: "task", context: {} }),
    ).rejects.toMatchObject({
      nonRetryable: true,
      type: "AgentRunInterrupted",
    });
  });

  it("answers the persisted failure of the run an earlier attempt began", async () => {
    inActivity({ run_begun: true, execution_id: "run-1" });
    persistedStatus("Failed");

    const result = await executeAgentActivity({
      agentId: AGENT,
      input: "task",
      context: {},
      tenantId: "tenant-a",
    });

    expect(executeAgentMock).not.toHaveBeenCalled();
    expect(cancelMock).not.toHaveBeenCalled();
    expect(result).toMatchObject({
      status: "failed",
      error: "Execution reached persisted failed state",
      execution_id: "run-1",
    });
  });

  /** The orchestrator's answer for run-1 once it has ended: its output and its error. */
  function endedRun(
    status: string,
    final_output: string | null,
    error: string | null,
  ) {
    fetchMock.mockResolvedValue({
      ok: true,
      status: 200,
      json: async () => ({
        id: "run-1",
        agent_id: AGENT,
        status,
        tenant_id: "tenant-a",
        final_output,
        error,
      }),
    });
  }

  it("answers the output of the completed run an earlier attempt began, as the stream's terminal event would", async () => {
    inActivity({ run_begun: true, execution_id: "run-1" });
    endedRun(
      "Completed",
      '```json\n{"answer": "done", "score": 0.9}\n```',
      null,
    );

    const result = await executeAgentActivity({
      agentId: AGENT,
      input: "task",
      context: {},
      tenantId: "tenant-a",
    });

    expect(executeAgentMock).not.toHaveBeenCalled();
    expect(cancelMock).not.toHaveBeenCalled();
    expect(result).toEqual({
      status: "completed",
      output: { answer: "done", score: 0.9 },
      iterations: 0,
      execution_id: "run-1",
      score: 0.9,
    });
  });

  it("retries a run its node lost as a new run: clears the heartbeat details and fails retryable (ADR-152 D5.8)", async () => {
    for (const reason of [
      "owner_lost: The cluster node running this execution died",
      "owner_restarted: The orchestrator restarted while this execution was running",
      "node_drained: The cluster node running this execution was stopping",
    ]) {
      inActivity({ run_begun: true, execution_id: "run-1" });
      endedRun("Failed", null, reason);

      const failure = await executeAgentActivity({
        agentId: AGENT,
        input: "task",
        context: {},
        tenantId: "tenant-a",
      }).catch((e) => e);

      expect(failure).toBeInstanceOf(ApplicationFailure);
      expect(failure.type).toBe("AgentRunLost");
      expect(failure.nonRetryable).toBe(false);
      expect(heartbeat).toHaveBeenLastCalledWith({ run_begun: false });
      expect(executeAgentMock).not.toHaveBeenCalled();
      expect(cancelMock).not.toHaveBeenCalled();
    }
  });

  it("retries a live run whose stream ends owner_lost, and cancels nothing", async () => {
    inActivity(undefined);
    executeAgentMock.mockResolvedValueOnce([
      {
        event_type: "ExecutionFailed",
        execution_id: "run-1",
        timestamp: "2026-11-26T19:00:00Z",
        reason: "owner_lost: The cluster node running this execution died",
        total_iterations: 1,
      },
    ]);

    const failure = await executeAgentActivity({
      agentId: AGENT,
      input: "task",
      context: {},
      tenantId: "tenant-a",
    }).catch((e) => e);

    expect(failure).toBeInstanceOf(ApplicationFailure);
    expect(failure.type).toBe("AgentRunLost");
    expect(failure.nonRetryable).toBe(false);
    expect(heartbeat).toHaveBeenLastCalledWith({ run_begun: false });
    expect(cancelMock).not.toHaveBeenCalled();
  });

  it("answers any other failure of a run as before, not retried", async () => {
    inActivity({ run_begun: true, execution_id: "run-1" });
    endedRun("Failed", null, "owner_lostness is not a reason prefix");

    expect(
      await executeAgentActivity({
        agentId: AGENT,
        input: "task",
        context: {},
        tenantId: "tenant-a",
      }),
    ).toMatchObject({
      status: "failed",
      error: "owner_lostness is not a reason prefix",
    });
  });

  it("answers the error of the failed run an earlier attempt began", async () => {
    inActivity({ run_begun: true, execution_id: "run-1" });
    endedRun("Failed", null, "the model refused the request");

    const result = await executeAgentActivity({
      agentId: AGENT,
      input: "task",
      context: {},
      tenantId: "tenant-a",
    });

    expect(executeAgentMock).not.toHaveBeenCalled();
    expect(cancelMock).not.toHaveBeenCalled();
    expect(result).toEqual({
      status: "failed",
      error: "the model refused the request",
      iterations: 0,
      execution_id: "run-1",
    });
  });

  it("answers as before when the run's record carries neither its output nor its error", async () => {
    inActivity({ run_begun: true, execution_id: "run-1" });
    persistedStatus("Completed");

    expect(
      await executeAgentActivity({
        agentId: AGENT,
        input: "task",
        context: {},
        tenantId: "tenant-a",
      }),
    ).toEqual({
      status: "completed",
      output: "",
      iterations: 0,
      execution_id: "run-1",
    });

    inActivity({ run_begun: true, execution_id: "run-1" });
    endedRun("Cancelled", null, null);

    expect(
      await executeAgentActivity({
        agentId: AGENT,
        input: "task",
        context: {},
        tenantId: "tenant-a",
      }),
    ).toEqual({
      status: "failed",
      error: "Execution reached persisted cancelled state",
      iterations: 0,
      execution_id: "run-1",
    });
  });

  it("starts no second run when an earlier attempt's details say a run began with no id, and is not retried", async () => {
    inActivity({ run_begun: true });

    const failure = await executeAgentActivity({
      agentId: AGENT,
      input: "task",
      context: {},
      tenantId: "tenant-a",
    }).catch((error: unknown) => error);

    expect(executeAgentMock).not.toHaveBeenCalled();
    expect(cancelMock).not.toHaveBeenCalled();
    expect(failure).toBeInstanceOf(ApplicationFailure);
    expect((failure as ApplicationFailure).nonRetryable).toBe(true);
    expect((failure as ApplicationFailure).type).toBe("AgentRunAlreadyBegun");
  });

  it("never writes run_begun into its heartbeat details without the run's id", async () => {
    inActivity();
    executeAgentMock.mockImplementation(
      async (_request: unknown, hooks?: Hooks) => {
        // ExecutionStarted: the run has begun, its id not yet known.
        hooks?.onRunBegun?.();
        hooks?.onRunId?.("run-1");
        return [
          {
            event_type: "ExecutionCompleted",
            execution_id: "run-1",
            timestamp: "2026-10-11T00:00:00Z",
            final_output: "ok",
            total_iterations: 1,
          },
        ];
      },
    );

    await executeAgentActivity({ agentId: AGENT, input: "task", context: {} });

    for (const [details] of heartbeat.mock.calls) {
      if ((details as { run_begun?: boolean }).run_begun) {
        expect(details).toEqual({ run_begun: true, execution_id: "run-1" });
      }
    }
    expect(heartbeat).toHaveBeenCalledWith({
      run_begun: true,
      execution_id: "run-1",
    });
  });

  it("retries a transport failure before the run has begun", async () => {
    inActivity();
    const unavailable = Object.assign(
      new Error("14 UNAVAILABLE: no connection"),
      {
        code: 14,
      },
    );
    executeAgentMock.mockRejectedValue(unavailable);

    const failure = await executeAgentActivity({
      agentId: AGENT,
      input: "task",
      context: {},
    }).catch((error: unknown) => error);

    expect(failure).toBe(unavailable);
    expect(failure).not.toBeInstanceOf(ApplicationFailure);
    expect(cancelMock).not.toHaveBeenCalled();
  });

  it("is not retried when the run's stream fails after the run has begun, and cancels the run", async () => {
    inActivity();
    executeAgentMock.mockImplementation(
      async (_request: unknown, hooks?: Hooks) => {
        hooks?.onRunBegun?.();
        hooks?.onRunId?.("run-1");
        throw Object.assign(new Error("13 INTERNAL: RST_STREAM"), { code: 13 });
      },
    );

    const failure = await executeAgentActivity({
      agentId: AGENT,
      input: "task",
      context: {},
      tenantId: "tenant-a",
    }).catch((error: unknown) => error);

    expect(failure).toBeInstanceOf(ApplicationFailure);
    expect((failure as ApplicationFailure).nonRetryable).toBe(true);
    expect(cancelMock).toHaveBeenCalledWith("run-1", "tenant-a");
    expect(heartbeat).toHaveBeenLastCalledWith({
      run_begun: true,
      execution_id: "run-1",
    });
  });

  it("asks the orchestrator to cancel its run when the activity ends before the run", async () => {
    inActivity();
    executeAgentMock.mockImplementation(
      (_request: unknown, hooks?: Hooks) =>
        new Promise((_resolve, reject) => {
          const ended = () =>
            reject(
              new Error(
                "ExecuteAgent stream ended by the caller before the run's end",
              ),
            );
          hooks?.onRunBegun?.();
          hooks?.onRunId?.("run-1");
          hooks?.signal?.addEventListener("abort", ended);
          // The activity times out: Temporal cancels it.
          controller.abort(new CancelledFailure("TIMED_OUT"));
          // A caller that passes no signal is never told: its stream ends here.
          if (!hooks?.signal) ended();
        }),
    );

    const failure = await executeAgentActivity({
      agentId: AGENT,
      input: "task",
      context: {},
      tenantId: "tenant-a",
    }).catch((error: unknown) => error);

    expect(cancelMock).toHaveBeenCalledWith("run-1", "tenant-a");
    expect(failure).toBeInstanceOf(CancelledFailure);
  });

  it("gives the client its own start-to-close as the step's timeout, which bounds the status polling", async () => {
    inActivity();
    executeAgentMock.mockResolvedValue([
      {
        event_type: "ExecutionCompleted",
        execution_id: "run-1",
        timestamp: "2026-10-09T00:00:00Z",
        final_output: "ok",
        total_iterations: 1,
      },
    ]);

    await executeAgentActivity({ agentId: AGENT, input: "task", context: {} });

    expect(executeAgentMock.mock.calls[0][1]).toMatchObject({
      stepTimeoutMs: 1_860_000,
    });
  });

  // AEGIS ADR-100 D5.
  it("resolves an agent's name in the run's tenant and starts it there", async () => {
    fetchMock.mockResolvedValue({
      ok: true,
      status: 200,
      json: async () => ({ id: AGENT }),
    });
    executeAgentMock.mockResolvedValue([
      {
        event_type: "ExecutionCompleted",
        execution_id: "run-1",
        timestamp: "2026-10-09T00:00:00Z",
        final_output: "ok",
        total_iterations: 1,
      },
    ]);

    await executeAgentActivity({
      agentId: "my-writer",
      input: "task",
      context: {},
      tenantId: "tenant-a",
    });

    expect(fetchMock.mock.calls).toEqual([
      [
        "http://orchestrator.test/v1/agents/lookup/my-writer",
        {
          headers: {
            Authorization: "Bearer test-token",
            "X-Tenant-Id": "tenant-a",
          },
        },
      ],
    ]);
    expect(executeAgentMock.mock.calls[0][0]).toMatchObject({
      agent_id: AGENT,
      tenant_id: "tenant-a",
    });
  });

  it("sends no timeout_seconds: the orchestrator bounds the run by the agent's own limit", async () => {
    executeAgentMock.mockResolvedValue([
      {
        event_type: "ExecutionCompleted",
        execution_id: "run-1",
        timestamp: "2026-10-09T00:00:00Z",
        final_output: "ok",
        total_iterations: 1,
      },
    ]);

    await executeAgentActivity({ agentId: AGENT, input: "task", context: {} });

    expect(executeAgentMock.mock.calls[0][0]).not.toHaveProperty(
      "timeout_seconds",
    );
  });
});

describe("agentRunLimitSecondsActivity", () => {
  const AGENT = "123e4567-e89b-12d3-a456-426614174000";
  const fetchMock = vi.fn();

  beforeEach(() => {
    fetchMock.mockReset();
    vi.stubGlobal("fetch", fetchMock);
    process.env.AEGIS_ORCHESTRATOR_URL = "http://orchestrator.test";
  });

  function agentWithTimeout(timeout?: string) {
    fetchMock.mockResolvedValue({
      ok: true,
      status: 200,
      json: async () => ({
        id: AGENT,
        manifest: {
          spec: {
            security:
              timeout === undefined ? undefined : { resources: { timeout } },
          },
        },
      }),
    });
  }

  const limitOf = (params: { agentId: string; tenantId?: string }) =>
    (
      (activitiesModule as Record<string, unknown>)
        .agentRunLimitSecondsActivity as (p: typeof params) => Promise<number>
    )(params);

  it.each([
    ["1200s", 1200],
    ["20m", 1200],
    ["1h", 3600],
    ["900", 900],
    [undefined, 1800],
  ])(
    "reads the agent's run limit %s as %d seconds",
    async (timeout, seconds) => {
      agentWithTimeout(timeout);

      await expect(
        limitOf({ agentId: AGENT, tenantId: "tenant-a" }),
      ).resolves.toBe(seconds);
      expect(fetchMock).toHaveBeenCalledWith(
        `http://orchestrator.test/v1/agents/${AGENT}`,
        {
          headers: {
            Authorization: "Bearer test-token",
            "X-Tenant-Id": "tenant-a",
          },
        },
      );
    },
  );
});

// The Forge's repository steps (RunRepositoryAction): the activity names the
// run and the action, and answers the orchestrator's fields as it gave them.
describe("runRepositoryActionActivity", () => {
  beforeEach(() => {
    runRepositoryActionMock.mockReset();
  });

  it("sends the run, the action and the commit's message, in the run's tenant", async () => {
    runRepositoryActionMock.mockResolvedValue({
      commit_sha: "abc1234",
      branch: "aegis/run-exec-1",
      ref: "main",
    });

    const answer = await activitiesModule.runRepositoryActionActivity({
      workflow_execution_id: "exec-1",
      action: "commit",
      message: "the-forge: name the judge",
      tenant_id: "tenant-a",
    });

    expect(runRepositoryActionMock).toHaveBeenCalledWith(
      {
        workflow_execution_id: "exec-1",
        action: "commit",
        message: "the-forge: name the judge",
      },
      "tenant-a",
    );
    expect(answer).toEqual({
      commit_sha: "abc1234",
      branch: "aegis/run-exec-1",
      ref: "main",
      diff: undefined,
      sentence: undefined,
    });
  });

  it("sends no message for a diff or a landing", async () => {
    runRepositoryActionMock.mockResolvedValue({
      branch: "aegis/run-exec-1",
      ref: "main",
      diff: "+x",
    });

    await activitiesModule.runRepositoryActionActivity({
      workflow_execution_id: "exec-1",
      action: "diff",
      message: "ignored",
    });

    expect(runRepositoryActionMock).toHaveBeenCalledWith(
      { workflow_execution_id: "exec-1", action: "diff" },
      undefined,
    );
  });

  // Carbon-forge's tree actions (AEGIS ADR-147): `tree_write` carries the
  // change's message and `tree_land` the lane's intent; `tree_diff` takes none.
  // The deploy actions (AEGIS ADR-149): `tree_cut` and `archive_render` carry
  // the cut's name as the message; `archive_push` takes none;
  // `archive_deploy_wait` carries its message unchanged, a bare cut name or a
  // JSON object the orchestrator parses.
  it.each([
    ["tree_write", "carbon-forge: name the judge"],
    ["tree_land", "carbon-forge: name the judge"],
    ["tree_cut", "forge/pilot"],
    ["archive_render", "forge/pilot"],
    ["archive_deploy_wait", "forge-pilot"],
    [
      "archive_deploy_wait",
      '{"cut": "forge-pilot", "timeout_seconds": 2400, "no_run_grace_seconds": 600}',
    ],
    // Carbon Forge ADR-0228 D5: an alert step's arguments as one JSON object.
    [
      "alert_raise",
      '{"source":"aegis","severity":"high","subject":"x","dedupe_key":"k"}',
    ],
    ["alert_resolve", '{"source":"aegis","dedupe_key":"k"}'],
    ["alert_heartbeat", '{"source":"aegis"}'],
  ] as const)(
    "sends the message with '%s', in the run's tenant",
    async (action, message) => {
      runRepositoryActionMock.mockResolvedValue({
        branch: "aegis/run-exec-1",
        ref: "main",
      });

      await activitiesModule.runRepositoryActionActivity({
        workflow_execution_id: "exec-1",
        action,
        message,
        tenant_id: "tenant-a",
      });

      expect(runRepositoryActionMock).toHaveBeenCalledWith(
        { workflow_execution_id: "exec-1", action, message },
        "tenant-a",
      );
    },
  );

  it("sends no message for a tree diff", async () => {
    runRepositoryActionMock.mockResolvedValue({
      branch: "aegis/run-exec-1",
      ref: "main",
      diff: "+x",
    });

    await activitiesModule.runRepositoryActionActivity({
      workflow_execution_id: "exec-1",
      action: "tree_diff",
      message: "ignored",
    });

    expect(runRepositoryActionMock).toHaveBeenCalledWith(
      { workflow_execution_id: "exec-1", action: "tree_diff" },
      undefined,
    );
  });

  // carbon-forge's DRIFT (AEGIS ADR-147 Update
  // `drift-report-at-the-gate-2026-10-23`): `drift_report` takes no argument.
  it("sends no message for a drift report", async () => {
    runRepositoryActionMock.mockResolvedValue({
      commit_sha: "9f2c0e1a",
      branch:
        "seam_changed_without_record=0 seam_changed_with_record=0 pending=0",
      ref: "code/aegis-platform-deployment",
      diff: "{}",
    });

    const answer = await activitiesModule.runRepositoryActionActivity({
      workflow_execution_id: "exec-1",
      action: "drift_report",
      message: "ignored",
      tenant_id: "tenant-a",
    });

    expect(runRepositoryActionMock).toHaveBeenCalledWith(
      { workflow_execution_id: "exec-1", action: "drift_report" },
      "tenant-a",
    );
    expect(answer).toEqual({
      commit_sha: "9f2c0e1a",
      branch:
        "seam_changed_without_record=0 seam_changed_with_record=0 pending=0",
      ref: "code/aegis-platform-deployment",
      diff: "{}",
      sentence: undefined,
    });
  });

  it("sends no message for an archive push", async () => {
    runRepositoryActionMock.mockResolvedValue({
      commit_sha: "abc1234",
      branch: "main",
      ref: "nn/forge/pilot",
    });

    await activitiesModule.runRepositoryActionActivity({
      workflow_execution_id: "exec-1",
      action: "archive_push",
      message: "ignored",
    });

    expect(runRepositoryActionMock).toHaveBeenCalledWith(
      { workflow_execution_id: "exec-1", action: "archive_push" },
      undefined,
    );
  });

  it("answers the refusal's sentence, and no empty field as a value", async () => {
    runRepositoryActionMock.mockResolvedValue({
      commit_sha: "",
      branch: "",
      ref: "",
      diff: "",
      sentence: "this run holds no repository",
      _sentence: "sentence",
    });

    const answer = await activitiesModule.runRepositoryActionActivity({
      workflow_execution_id: "exec-1",
      action: "land",
    });

    expect(answer).toEqual({
      commit_sha: undefined,
      branch: "",
      ref: "",
      diff: undefined,
      sentence: "this run holds no repository",
    });
  });

  it("throws the transport's error", async () => {
    runRepositoryActionMock.mockRejectedValue(new Error("UNAVAILABLE"));

    await expect(
      activitiesModule.runRepositoryActionActivity({
        workflow_execution_id: "exec-1",
        action: "diff",
      }),
    ).rejects.toThrow("UNAVAILABLE");
  });
});

// The image generation step (RunImageGenerate): the activity names the run and
// the rendered arguments, `count` as an integer, and answers the orchestrator's
// files as it gave them.
describe("runImageGenerateActivity", () => {
  beforeEach(() => {
    runImageGenerateMock.mockReset();
  });

  const file = {
    volume_id: "vol-run-1",
    path: "generated/1.png",
    content_type: "image/png",
    size_bytes: 897323,
  };

  it("sends the run, the prompt and every argument the state set, count as an integer, in the run's tenant", async () => {
    runImageGenerateMock.mockResolvedValue({ files: [file] });

    const answer = await activitiesModule.runImageGenerateActivity({
      workflow_execution_id: "exec-1",
      prompt: "a monkey reading",
      alias: "image",
      size: "1024x1024",
      count: "2",
      path: "covers/",
      tenant_id: "tenant-a",
    });

    expect(runImageGenerateMock).toHaveBeenCalledTimes(1);
    expect(runImageGenerateMock.mock.calls[0][0]).toEqual({
      workflow_execution_id: "exec-1",
      prompt: "a monkey reading",
      alias: "image",
      size: "1024x1024",
      count: 2,
      path: "covers/",
    });
    expect(runImageGenerateMock.mock.calls[0][1]).toBe("tenant-a");
    expect(answer).toEqual({ files: [file], sentence: undefined });
  });

  it("sends no optional argument the state did not set, and none as an empty string", async () => {
    runImageGenerateMock.mockResolvedValue({ files: [file] });

    await activitiesModule.runImageGenerateActivity({
      workflow_execution_id: "exec-1",
      prompt: "a monkey",
      alias: "",
      path: "",
    });

    expect(runImageGenerateMock.mock.calls[0][0]).toEqual({
      workflow_execution_id: "exec-1",
      prompt: "a monkey",
    });
    expect(runImageGenerateMock.mock.calls[0][1]).toBeUndefined();
  });

  it.each(["0", "5", "2.5", "two", "-1", "1e1", " "])(
    "answers count '%s' as a failed state with the sentence, before any call",
    async (count) => {
      const answer = await activitiesModule.runImageGenerateActivity({
        workflow_execution_id: "exec-1",
        prompt: "a monkey",
        count,
      });

      expect(runImageGenerateMock).not.toHaveBeenCalled();
      expect(answer).toEqual({ files: [], sentence: "'count' is 1 to 4" });
    },
  );

  it("answers the refusal's sentence with no files, and an unset sentence absent", async () => {
    runImageGenerateMock.mockResolvedValue({
      files: [],
      sentence: "this node has no image generation model",
    });

    const refused = await activitiesModule.runImageGenerateActivity({
      workflow_execution_id: "exec-1",
      prompt: "a monkey",
    });
    expect(refused).toEqual({
      files: [],
      sentence: "this node has no image generation model",
    });

    runImageGenerateMock.mockResolvedValue({ files: [file], sentence: "" });
    const drawn = await activitiesModule.runImageGenerateActivity({
      workflow_execution_id: "exec-1",
      prompt: "a monkey",
    });
    expect(drawn).toEqual({ files: [file], sentence: undefined });
  });

  it("throws the transport's error", async () => {
    runImageGenerateMock.mockRejectedValue(new Error("UNAVAILABLE"));

    await expect(
      activitiesModule.runImageGenerateActivity({
        workflow_execution_id: "exec-1",
        prompt: "a monkey",
      }),
    ).rejects.toThrow("UNAVAILABLE");
  });
});

// A step names the state it is, which the orchestrator's gate checks against
// the run's registered manifest before an `approval: unattended` decides the
// call (AEGIS ADR-164, Update of 2026-12-16, item 3).
describe("a step names its state", () => {
  beforeEach(() => {
    runRepositoryActionMock.mockReset();
    runHostActionMock.mockReset();
    activityContext.current = undefined;
  });

  it("sends a repository step's state as state_name", async () => {
    runRepositoryActionMock.mockResolvedValue({ branch: "", ref: "main" });

    await activitiesModule.runRepositoryActionActivity({
      workflow_execution_id: "exec-1",
      action: "land",
      state_name: "LAND",
      tenant_id: "tenant-a",
    });

    expect(runRepositoryActionMock).toHaveBeenCalledWith(
      { workflow_execution_id: "exec-1", action: "land", state_name: "LAND" },
      "tenant-a",
    );
  });

  it("sends a host step's state as state_name", async () => {
    runHostActionMock.mockResolvedValue({ result_json: "{}", ok: true });

    await activitiesModule.runHostActionActivity({
      workflow_execution_id: "exec-1",
      action: "host_state_apply",
      args: { name: "web" },
      state_name: "APPLY",
      tenant_id: "tenant-a",
    });

    expect(runHostActionMock).toHaveBeenCalledWith(
      {
        workflow_execution_id: "exec-1",
        action: "host_state_apply",
        args_json: '{"name":"web"}',
        state_name: "APPLY",
      },
      "tenant-a",
    );
  });
});

describe("a host action heartbeats while it runs, and a gated one's approval is waited for apart from it (ADR-157 D6)", () => {
  beforeEach(() => {
    runHostActionMock.mockReset();
    activityContext.current = undefined;
  });

  function inActivity() {
    const heartbeat = vi.fn();
    activityContext.current = {
      info: { heartbeatDetails: undefined, startToCloseTimeoutMs: 7_200_000 },
      heartbeat,
      cancellationSignal: new AbortController().signal,
    };
    return heartbeat;
  }

  it("heartbeats while the orchestrator runs the action and stops once it answers", async () => {
    vi.useFakeTimers();
    try {
      const heartbeat = inActivity();
      let finish: (answer: unknown) => void = () => {};
      runHostActionMock.mockReturnValueOnce(
        new Promise((resolve) => {
          finish = resolve;
        }),
      );

      const step = activitiesModule.runHostActionActivity({
        workflow_execution_id: "exec-1",
        action: "host_state_apply",
        args: { name: "temporal-worker-pod" },
        tenant_id: "t-465fa94f-36a6-464b-b82d-88f2bc07b03e",
      });
      await vi.advanceTimersByTimeAsync(
        3 * activitiesModule.HOST_ACTION_HEARTBEAT_INTERVAL_MS,
      );
      expect(heartbeat.mock.calls.length).toBeGreaterThanOrEqual(3);

      finish({ result_json: '{"failed_hosts":0}', ok: true });
      await expect(step).resolves.toEqual({
        result_json: '{"failed_hosts":0}',
        ok: true,
        sentence: undefined,
      });
      const beatsAtEnd = heartbeat.mock.calls.length;
      await vi.advanceTimersByTimeAsync(
        3 * activitiesModule.HOST_ACTION_HEARTBEAT_INTERVAL_MS,
      );
      expect(heartbeat.mock.calls.length).toBe(beatsAtEnd);
    } finally {
      vi.useRealTimers();
      activityContext.current = undefined;
    }
  });

  it("waits for a gated action's approval by reading its outcome, heartbeating, until it is answered", async () => {
    vi.useFakeTimers();
    try {
      const heartbeat = inActivity();
      const pending = {
        result_json: JSON.stringify({
          approval_pending: {
            approval_id: "a-1",
            tool: "aegis.host_state.apply",
          },
        }),
        ok: false,
        sentence: "waits",
      };
      const running = {
        result_json: JSON.stringify({
          approval_running: { approval_id: "a-1" },
        }),
        ok: false,
        sentence: "running",
      };
      runHostActionMock
        .mockResolvedValueOnce(pending)
        .mockResolvedValueOnce(running)
        .mockResolvedValueOnce({ result_json: '{"failed_hosts":0}', ok: true });

      const wait = activitiesModule.awaitHostActionApprovalActivity({
        workflow_execution_id: "exec-1",
        approval_id: "a-1",
        tenant_id: "t-465fa94f-36a6-464b-b82d-88f2bc07b03e",
      });
      await vi.advanceTimersByTimeAsync(
        3 * activitiesModule.HOST_ACTION_APPROVAL_POLL_MS,
      );

      await expect(wait).resolves.toEqual({
        result_json: '{"failed_hosts":0}',
        ok: true,
        sentence: undefined,
      });
      expect(runHostActionMock).toHaveBeenCalledTimes(3);
      for (const call of runHostActionMock.mock.calls) {
        expect(call[0]).toEqual({
          workflow_execution_id: "exec-1",
          action: "host_action_outcome",
          args_json: '{"approval_id":"a-1"}',
        });
        expect(call[1]).toBe("t-465fa94f-36a6-464b-b82d-88f2bc07b03e");
      }
      expect(heartbeat).toHaveBeenCalled();
    } finally {
      vi.useRealTimers();
      activityContext.current = undefined;
    }
  });
});

// AEGIS ADR-152, Update `steps-by-size-2026-12-23`.
describe("a container state's room on a server", () => {
  const params = {
    workflow_execution_id: "exec-1",
    state_name: "CHECK",
    tenant_id: "t-1",
  };

  beforeEach(() => runHostActionMock.mockReset());

  it.each([
    [{ ok: true, result_json: '{"node_id":"node-2"}' }, { node_id: "node-2" }],
    [{ ok: true, result_json: "null" }, {}],
    [
      {
        ok: false,
        result_json: '{"wait_seconds":15}',
        sentence: "Step CHECK asks for 8 GiB and 4 CPUs. It waits: …",
      },
      { wait_seconds: 15 },
    ],
    [
      { ok: false, result_json: "null", sentence: "Step CHECK asks for …" },
      { refused: "Step CHECK asks for …" },
    ],
  ])("reads the orchestrator's answer %j", async (answer, expected) => {
    runHostActionMock.mockResolvedValueOnce(answer);

    await expect(
      activitiesModule.takeStepRoomActivity({ ...params, only_node: "node-2" }),
    ).resolves.toEqual(expected);
    expect(runHostActionMock).toHaveBeenCalledWith(
      {
        workflow_execution_id: "exec-1",
        action: "step_room_take",
        args_json: '{"only_node":"node-2"}',
        state_name: "CHECK",
      },
      "t-1",
    );
  });

  it("is given back by the state's name", async () => {
    runHostActionMock.mockResolvedValueOnce({ ok: true, result_json: "null" });

    await activitiesModule.giveBackStepRoomActivity(params);

    expect(runHostActionMock).toHaveBeenCalledWith(
      {
        workflow_execution_id: "exec-1",
        action: "step_room_give_back",
        args_json: "{}",
        state_name: "CHECK",
      },
      "t-1",
    );
  });
});

describe("an Agent state's judges", () => {
  beforeEach(() => {
    validateWithJudgesMock.mockReset();
  });

  it("are asked for their verdict in the run's tenant", async () => {
    validateWithJudgesMock.mockResolvedValueOnce({
      score: 0.9,
      confidence: 0.9,
      binary_valid: true,
      reasoning: "",
      individual_results: [],
    });

    await activitiesModule.validateOutputActivity({
      output: "the work",
      judges: [{ agent_id: "my-judge" }],
      tenantId: "tenant-a",
    });

    expect(validateWithJudgesMock).toHaveBeenCalledOnce();
    expect(validateWithJudgesMock.mock.calls[0][1]).toBe("tenant-a");
  });
});

// The image build (RunImageBuild, AEGIS ADR-174): the activity sends the
// rendered build for the run's state and answers the orchestrator's outcome
// with every field it did not set absent, never "".
describe("runImageBuildActivity", () => {
  beforeEach(() => {
    runImageBuildMock.mockReset();
  });

  const params = {
    workflow_execution_id: "exec-1",
    state_name: "APP_IMAGE",
    name: "app",
    source: { tree: "repos/nuclear-notes", revision: "8139" },
    context: ".",
    file: "apps/web/Dockerfile",
    platforms: ["linux/amd64"],
    build_args: { IMAGE_SHA: "8139" },
    destination: "nuclear-notes/app",
    timeout: "900s",
    tenant_id: "tenant-a",
  };

  it("sends the build in the run's tenant and answers a pushed image with its registry and digest", async () => {
    const digest = `sha256:${"a".repeat(64)}`;
    runImageBuildMock.mockResolvedValue({
      outcome: "IMAGE_BUILD_OUTCOME_BUILT",
      image: `registry.example/nuclear-notes/app@${digest}`,
      image_id: `sha256:${"b".repeat(64)}`,
      registry: "registry.example",
      digest,
      node_id: "node-1",
      duration_ms: 61000,
      log: "STEP 1/9",
    });

    const answer = await activitiesModule.runImageBuildActivity({
      ...params,
      target: "app",
    });

    expect(runImageBuildMock).toHaveBeenCalledTimes(1);
    // The tenant rides the call's metadata, not the request.
    const request: Record<string, unknown> = { ...params };
    delete request.tenant_id;
    expect(runImageBuildMock.mock.calls[0][0]).toEqual({
      ...request,
      target: "app",
    });
    expect(runImageBuildMock.mock.calls[0][1]).toBe("tenant-a");
    expect(answer).toEqual({
      outcome: "built",
      image: `registry.example/nuclear-notes/app@${digest}`,
      image_id: `sha256:${"b".repeat(64)}`,
      registry: "registry.example",
      digest,
      node_id: "node-1",
      duration_ms: 61000,
      log: "STEP 1/9",
    });
  });

  it("sends no target or network the state did not set", async () => {
    runImageBuildMock.mockResolvedValue({
      outcome: "IMAGE_BUILD_OUTCOME_BUILT",
      image: `sha256:${"c".repeat(64)}`,
      image_id: `sha256:${"c".repeat(64)}`,
      registry: "",
      digest: "",
      node_id: "node-2",
      duration_ms: 5,
      log: "",
    });

    const answer = await activitiesModule.runImageBuildActivity({
      ...params,
      target: "",
    });

    expect(runImageBuildMock.mock.calls[0][0]).not.toHaveProperty("target");
    expect(runImageBuildMock.mock.calls[0][0]).not.toHaveProperty("network");
    expect(answer).toEqual({
      outcome: "built",
      image: `sha256:${"c".repeat(64)}`,
      image_id: `sha256:${"c".repeat(64)}`,
      node_id: "node-2",
      duration_ms: 5,
      log: "",
    });
  });

  it.each([
    ["IMAGE_BUILD_OUTCOME_REFUSED", "refused"],
    ["IMAGE_BUILD_OUTCOME_FAILED", "failed"],
    ["IMAGE_BUILD_OUTCOME_TIMED_OUT", "timed_out"],
    ["IMAGE_BUILD_OUTCOME_UNSPECIFIED", "unspecified"],
  ])("answers %s as '%s' with the sentence", async (wire, outcome) => {
    runImageBuildMock.mockResolvedValue({
      outcome: wire,
      node_id: "node-1",
      duration_ms: 0,
      log: "",
      sentence: "node node-1 is not a build host",
    });

    const answer = await activitiesModule.runImageBuildActivity(params);

    expect(answer).toEqual({
      outcome,
      node_id: "node-1",
      duration_ms: 0,
      log: "",
      sentence: "node node-1 is not a build host",
    });
  });

  // Else the orchestrator would build, and push, for a run that is over.
  it("ends its call to the orchestrator when it is cancelled, and ends as cancelled", async () => {
    const cancelling = new AbortController();
    activityContext.current = {
      info: { heartbeatDetails: undefined },
      heartbeat: vi.fn(),
      cancellationSignal: cancelling.signal,
    };
    try {
      runImageBuildMock.mockImplementation(
        (_request: unknown, _tenant: unknown, signal?: AbortSignal) =>
          new Promise((_resolve, reject) => {
            signal?.addEventListener("abort", () =>
              reject(new Error("1 CANCELLED: Cancelled on client")),
            );
          }),
      );

      const build = activitiesModule.runImageBuildActivity(params);
      cancelling.abort(new Error("the state is over"));

      await expect(build).rejects.toThrow("the state is over");
    } finally {
      activityContext.current = undefined;
    }
  });

  // Its limit holds hours of waiting for another build (DEC-174 CLAUSE-12), so
  // a lost worker shows by its silence.
  it("heartbeats while the build waits and runs, and stops once it is answered", async () => {
    vi.useFakeTimers();
    try {
      const heartbeat = vi.fn();
      activityContext.current = {
        info: { heartbeatDetails: undefined },
        heartbeat,
        cancellationSignal: new AbortController().signal,
      };
      let finish: (response: unknown) => void = () => {};
      runImageBuildMock.mockReturnValue(
        new Promise((resolve) => {
          finish = resolve;
        }),
      );

      const build = activitiesModule.runImageBuildActivity(params);
      await vi.advanceTimersByTimeAsync(90_000);
      expect(heartbeat.mock.calls.length).toBeGreaterThanOrEqual(3);

      finish({
        outcome: "IMAGE_BUILD_OUTCOME_FAILED",
        node_id: "node-1",
        duration_ms: 0,
        log: "",
      });
      await build;
      const beatsAtEnd = heartbeat.mock.calls.length;
      await vi.advanceTimersByTimeAsync(90_000);
      expect(heartbeat.mock.calls.length).toBe(beatsAtEnd);
    } finally {
      vi.useRealTimers();
      activityContext.current = undefined;
    }
  });

  it("answers no more of a failed build's log than its run may take", async () => {
    runImageBuildMock.mockResolvedValue({
      outcome: "IMAGE_BUILD_OUTCOME_FAILED",
      node_id: "node-1",
      duration_ms: 1,
      log: `${"\u001b[0m".repeat(262_000)}error: exit code 1`,
      sentence: "the build failed",
    });
    const answer = await activitiesModule.runImageBuildActivity(params);
    expect(Buffer.byteLength(JSON.stringify(answer))).toBeLessThan(2_097_152);
    expect(answer.sentence).toBe("the build failed");
    expect(answer.log.endsWith("error: exit code 1")).toBe(true);
  });

  // Zaru ITEM-1681: the build host that takes the question answers its own
  // queue, which the run's builds are then sent to.
  describe("chooseBuildHostActivity", () => {
    afterEach(() => advertiseNodeTaskQueue(undefined));

    it("answers the queue of this worker's own node", async () => {
      advertiseNodeTaskQueue("aegis-agents@node-2");

      const answer = await activitiesModule.chooseBuildHostActivity();

      expect(answer).toEqual({ task_queue: "aegis-agents@node-2" });
    });

    it("fails on a worker that polls no queue of its node's", async () => {
      await expect(activitiesModule.chooseBuildHostActivity()).rejects.toThrow(
        "AEGIS_NODE_ID",
      );
    });
  });

  // A state with services is kept on the node whose worker answers.
  describe("chooseStateNodeActivity", () => {
    afterEach(() => advertiseNodeTaskQueue(undefined));

    it("answers the queue of this worker's own node, or none when it polls none", async () => {
      expect(await activitiesModule.chooseStateNodeActivity()).toEqual({});

      advertiseNodeTaskQueue("aegis-agents@node-2");

      expect(await activitiesModule.chooseStateNodeActivity()).toEqual({
        task_queue: "aegis-agents@node-2",
      });
    });
  });

  // AEGIS ADR-174 D6: the run's later states that use an unpushed image are
  // sent to the queue of the worker beside its build host.
  describe("with a queue of its node's own polled", () => {
    beforeEach(() => advertiseNodeTaskQueue("aegis-agents@node-2"));
    afterEach(() => advertiseNodeTaskQueue(undefined));

    it("answers a built image with that queue", async () => {
      runImageBuildMock.mockResolvedValue({
        outcome: "IMAGE_BUILD_OUTCOME_BUILT",
        image: `sha256:${"c".repeat(64)}`,
        image_id: `sha256:${"c".repeat(64)}`,
        node_id: "node-2",
        duration_ms: 5,
        log: "",
      });

      const answer = await activitiesModule.runImageBuildActivity(params);

      expect(answer.task_queue).toBe("aegis-agents@node-2");
    });

    it("answers a build that built nothing without it", async () => {
      runImageBuildMock.mockResolvedValue({
        outcome: "IMAGE_BUILD_OUTCOME_REFUSED",
        node_id: "node-2",
        duration_ms: 0,
        log: "",
        sentence: "node node-2 is not a build host",
      });

      const answer = await activitiesModule.runImageBuildActivity(params);

      expect(answer).not.toHaveProperty("task_queue");
    });
  });
});
