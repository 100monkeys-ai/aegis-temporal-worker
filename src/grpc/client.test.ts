import { EventEmitter } from "node:events";
import { beforeEach, describe, expect, it, vi } from "vitest";

const mocks = vi.hoisted(() => ({
  executeAgentRpcMock: vi.fn(),
  fetchMock: vi.fn(),
  closeMock: vi.fn(),
  waitForReadyMock: vi.fn(),
  createInsecureMock: vi.fn(() => "insecure-creds"),
  runtimeCtorMock: vi.fn(),
  metadataAddMock: vi.fn(),
  logger: {
    info: vi.fn(),
    error: vi.fn(),
    debug: vi.fn(),
    warn: vi.fn(),
  },
}));

vi.mock("@grpc/proto-loader", () => ({
  loadSync: vi.fn(() => ({})),
}));

vi.mock("@grpc/grpc-js", () => ({
  status: { UNAVAILABLE: 14 },
  credentials: {
    createInsecure: mocks.createInsecureMock,
  },
  loadPackageDefinition: vi.fn(() => ({
    aegis: {
      runtime: {
        v1: {
          AegisRuntime: mocks.runtimeCtorMock,
        },
      },
    },
  })),
  Metadata: class {
    entries: Array<[string, string]> = [];
    add(key: string, value: string) {
      this.entries.push([key, value]);
      mocks.metadataAddMock(key, value);
    }
  },
}));

vi.mock("../config.js", () => ({
  config: {
    grpc: {
      runtimeUrl: "runtime:50051",
      keepaliveTimeMs: 10_000,
      keepaliveTimeoutMs: 5_000,
      maxReconnectBackoffMs: 5_000,
      dnsMinTimeBetweenResolutionsMs: 5_000,
      connectTimeoutMs: 60_000,
    },
  },
}));

/** A server-stream call as grpc-js returns it: an emitter that can be cancelled. */
function mockCall() {
  const call = new EventEmitter() as EventEmitter & {
    cancel: ReturnType<typeof vi.fn>;
  };
  call.cancel = vi.fn();
  return call;
}

/** Let executeAgent reach its RPC (it awaits the token, then the channel). */
async function callStarted() {
  for (let i = 0; i < 20 && !mocks.executeAgentRpcMock.mock.calls.length; i++) {
    await Promise.resolve();
  }
  expect(mocks.executeAgentRpcMock).toHaveBeenCalled();
}

/** The channel is ready at once, as grpc-js reports a READY channel. */
function readyChannel(_deadline: number, callback: (error?: Error) => void) {
  callback();
}

vi.mock("../logger.js", () => ({
  logger: mocks.logger,
}));

vi.mock("../auth/token-manager.js", () => ({
  getServiceToken: vi.fn().mockResolvedValue("test-token"),
}));

describe("AegisRuntimeClient.executeAgent", () => {
  beforeEach(() => {
    vi.resetModules();
    vi.useRealTimers();
    mocks.executeAgentRpcMock.mockReset();
    mocks.fetchMock.mockReset();
    mocks.closeMock.mockReset();
    mocks.createInsecureMock.mockClear();
    mocks.runtimeCtorMock.mockReset();
    mocks.runtimeCtorMock.mockImplementation(function () {
      return {
        ExecuteAgent: mocks.executeAgentRpcMock,
        close: mocks.closeMock,
        waitForReady: mocks.waitForReadyMock,
      };
    });
    mocks.waitForReadyMock.mockReset();
    mocks.waitForReadyMock.mockImplementation(readyChannel);

    for (const fn of Object.values(mocks.logger)) {
      fn.mockReset();
    }

    vi.stubGlobal("fetch", mocks.fetchMock);
    process.env.AEGIS_EXECUTION_FALLBACK_IDLE_MS = "10";
    process.env.AEGIS_EXECUTION_FALLBACK_POLL_MS = "10";
    delete process.env.AEGIS_EXECUTION_FALLBACK_MAX_POLL_MS;
    delete process.env.AEGIS_EXECUTION_FALLBACK_MAX_RETRIES;
    process.env.AEGIS_ORCHESTRATOR_URL = "http://orchestrator.test";
  });

  it("resolves when the runtime stream ends after a terminal event", async () => {
    const call = mockCall();
    mocks.executeAgentRpcMock.mockReturnValue(call);

    const { aegisRuntimeClient } = await import("./client.js");

    const promise = aegisRuntimeClient.executeAgent({
      agent_id: "agent-1",
      input: "plan",
      context_json: "{}",
      timeout_seconds: 300,
    });

    await callStarted();

    call.emit("data", {
      event: "execution_completed",
      execution_completed: {
        execution_id: "exec-1",
        completed_at: "2026-03-22T08:32:12.572760Z",
        final_output: "done",
        total_iterations: 1,
      },
    });
    call.emit("end");

    await expect(promise).resolves.toMatchObject([
      {
        event_type: "ExecutionCompleted",
        execution_id: "exec-1",
        final_output: "done",
        total_iterations: 1,
      },
    ]);

    expect(mocks.logger.info).toHaveBeenCalledWith(
      expect.objectContaining({
        event_type: "ExecutionCompleted",
        event_count: 1,
        execution_id: "exec-1",
      }),
      "Agent execution reached terminal event",
    );
  });

  it("resolves as soon as a terminal event arrives, before stream end", async () => {
    const call = mockCall();
    mocks.executeAgentRpcMock.mockReturnValue(call);

    const { aegisRuntimeClient } = await import("./client.js");

    const promise = aegisRuntimeClient.executeAgent({
      agent_id: "agent-1",
      input: "plan",
      context_json: "{}",
      timeout_seconds: 300,
      parent_execution_id: "parent-1",
    });

    await callStarted();

    call.emit("data", {
      event: "execution_completed",
      execution_completed: {
        execution_id: "exec-2",
        completed_at: "2026-03-22T08:32:12.572760Z",
        final_output: "done",
        total_iterations: 1,
      },
    });

    await expect(
      Promise.race([
        promise,
        new Promise((resolve) => setTimeout(() => resolve("still-waiting"), 0)),
      ]),
    ).resolves.not.toBe("still-waiting");

    expect(mocks.logger.info).toHaveBeenCalledWith(
      expect.objectContaining({
        event_type: "ExecutionCompleted",
        event_count: 1,
        execution_id: "exec-2",
      }),
      "Agent execution reached terminal event",
    );
  });

  it("logs the backend failure reason when the runtime stream fails terminally", async () => {
    const call = mockCall();
    mocks.executeAgentRpcMock.mockReturnValue(call);

    const { aegisRuntimeClient } = await import("./client.js");

    const promise = aegisRuntimeClient.executeAgent({
      agent_id: "agent-1",
      input: "plan",
      context_json: "{}",
      timeout_seconds: 300,
    });

    await callStarted();

    call.emit("data", {
      event: "execution_failed",
      execution_failed: {
        execution_id: "exec-3",
        failed_at: "2026-03-22T08:32:12.572760Z",
        reason: "Failed to start execution: Parent execution exec-1 not found",
        total_iterations: 0,
      },
    });

    await expect(promise).resolves.toMatchObject([
      {
        event_type: "ExecutionFailed",
        execution_id: "exec-3",
        reason: "Failed to start execution: Parent execution exec-1 not found",
        total_iterations: 0,
      },
    ]);

    expect(mocks.logger.error).toHaveBeenCalledWith(
      expect.objectContaining({
        event_type: "ExecutionFailed",
        event_count: 1,
        execution_id: "exec-3",
        reason: "Failed to start execution: Parent execution exec-1 not found",
      }),
      "Agent execution failed",
    );
  });

  it("rejects when the runtime stream errors before completion", async () => {
    const call = mockCall();
    mocks.executeAgentRpcMock.mockReturnValue(call);

    const { aegisRuntimeClient } = await import("./client.js");

    const promise = aegisRuntimeClient.executeAgent({
      agent_id: "agent-1",
      input: "plan",
      context_json: "{}",
      timeout_seconds: 300,
    });

    await callStarted();

    call.emit("error", new Error("stream failed"));

    await expect(promise).rejects.toThrow("stream failed");
  });

  it("resolves from persisted completed state when the stream goes idle after non-terminal events", async () => {
    vi.useFakeTimers();
    const call = mockCall();
    mocks.executeAgentRpcMock.mockReturnValue(call);
    mocks.fetchMock.mockResolvedValue({
      ok: true,
      json: async () => ({ status: "Completed" }),
    });

    const { aegisRuntimeClient } = await import("./client.js");

    const promise = aegisRuntimeClient.executeAgent({
      agent_id: "agent-1",
      input: "plan",
      context_json: "{}",
      timeout_seconds: 300,
    });

    await callStarted();

    call.emit("data", {
      event: "iteration_completed",
      iteration_completed: {
        execution_id: "exec-4",
        iteration_number: 1,
        output: "registered workflow",
        completed_at: "2026-03-22T08:32:12.572760Z",
      },
    });

    await vi.advanceTimersByTimeAsync(25);

    await expect(promise).resolves.toMatchObject([
      {
        event_type: "ExecutionCompleted",
        execution_id: "exec-4",
        final_output: "registered workflow",
        total_iterations: 1,
      },
    ]);

    expect(mocks.fetchMock).toHaveBeenCalledWith(
      "http://orchestrator.test/v1/executions/exec-4",
      { headers: { Authorization: "Bearer test-token" } },
    );
    expect(mocks.logger.info).toHaveBeenCalledWith(
      expect.objectContaining({
        event_type: "ExecutionCompleted",
        execution_id: "exec-4",
      }),
      "Agent execution resolved from persisted terminal state",
    );
  });

  it("resolves from persisted failed state after the stream ends without a terminal event", async () => {
    const call = mockCall();
    mocks.executeAgentRpcMock.mockReturnValue(call);
    mocks.fetchMock.mockResolvedValue({
      ok: true,
      json: async () => ({ status: "Failed" }),
    });

    const { aegisRuntimeClient } = await import("./client.js");

    const promise = aegisRuntimeClient.executeAgent({
      agent_id: "agent-1",
      input: "plan",
      context_json: "{}",
      timeout_seconds: 300,
    });

    await callStarted();

    call.emit("data", {
      event: "iteration_failed",
      iteration_failed: {
        execution_id: "exec-5",
        iteration_number: 2,
        error: { message: "tool blew up" },
        failed_at: "2026-03-22T08:32:12.572760Z",
      },
    });
    call.emit("end");

    await expect(promise).resolves.toMatchObject([
      expect.objectContaining({
        event_type: "ExecutionFailed",
        execution_id: "exec-5",
        reason: "tool blew up",
        total_iterations: 2,
      }),
    ]);
  });

  it("answers the run's final event alone, however many tries came before it", async () => {
    const call = mockCall();
    mocks.executeAgentRpcMock.mockReturnValue(call);
    const { aegisRuntimeClient } = await import("./client.js");
    const promise = aegisRuntimeClient.executeAgent({
      agent_id: "agent-1",
      input: "plan",
      context_json: "{}",
      timeout_seconds: 300,
    });
    await callStarted();

    for (let n = 1; n <= 5; n++) {
      call.emit("data", {
        event: "iteration_completed",
        iteration_completed: {
          execution_id: "exec-7",
          iteration_number: n,
          output: `answer ${n}`,
        },
      });
    }
    call.emit("data", {
      event: "execution_completed",
      execution_completed: {
        execution_id: "exec-7",
        final_output: "answer 5",
        total_iterations: 5,
      },
    });

    const events = await promise;
    expect(events).toHaveLength(1);
    expect(events[0]).toMatchObject({
      event_type: "ExecutionCompleted",
      final_output: "answer 5",
      total_iterations: 5,
    });
    expect(mocks.logger.info).toHaveBeenCalledWith(
      expect.objectContaining({ event_count: 6, execution_id: "exec-7" }),
      "Agent execution reached terminal event",
    );
  });

  it("takes the latest output and the highest try when the stream ends early", async () => {
    const call = mockCall();
    mocks.executeAgentRpcMock.mockReturnValue(call);
    mocks.fetchMock.mockResolvedValue({
      ok: true,
      json: async () => ({ status: "Completed" }),
    });
    const { aegisRuntimeClient } = await import("./client.js");
    const promise = aegisRuntimeClient.executeAgent({
      agent_id: "agent-1",
      input: "plan",
      context_json: "{}",
      timeout_seconds: 300,
    });
    await callStarted();

    for (const [n, output] of [
      [1, "first"],
      [2, "second"],
      [3, undefined],
    ] as const) {
      call.emit("data", {
        event: "iteration_completed",
        iteration_completed: {
          execution_id: "exec-8",
          iteration_number: n,
          output,
        },
      });
    }
    call.emit("end");

    await expect(promise).resolves.toEqual([
      expect.objectContaining({
        event_type: "ExecutionCompleted",
        execution_id: "exec-8",
        final_output: "second",
        total_iterations: 3,
      }),
    ]);
  });

  /** Stream run exec-6's first iteration, then end the stream with no terminal event. */
  async function streamEndsWithoutTerminalEvent() {
    const call = mockCall();
    mocks.executeAgentRpcMock.mockReturnValue(call);
    const { aegisRuntimeClient } = await import("./client.js");
    const promise = aegisRuntimeClient.executeAgent({
      agent_id: "agent-1",
      input: "plan",
      context_json: "{}",
      timeout_seconds: 300,
    });
    await callStarted();
    call.emit("data", {
      event: "iteration_started",
      iteration_started: {
        execution_id: "exec-6",
        iteration_number: 1,
        started_at: "2026-10-12T00:00:00Z",
      },
    });
    call.emit("end");
    return promise;
  }

  it("ends the poll as a failure carrying the run's own error when the record names it beside its status", async () => {
    vi.useFakeTimers();
    process.env.AEGIS_EXECUTION_FALLBACK_MAX_RETRIES = "2";
    mocks.fetchMock.mockResolvedValue({
      ok: true,
      json: async () => ({
        id: "exec-6",
        status: "Failed",
        final_output: null,
        error: "the model refused the request",
      }),
    });

    const promise = streamEndsWithoutTerminalEvent();
    await vi.advanceTimersByTimeAsync(200);
    const result = await promise;

    expect(result[result.length - 1]).toMatchObject({
      event_type: "ExecutionFailed",
      execution_id: "exec-6",
      reason: "the model refused the request",
    });
  });

  it("reads an error with no status as a refusal of the read, not as the run's end", async () => {
    vi.useFakeTimers();
    process.env.AEGIS_EXECUTION_FALLBACK_MAX_RETRIES = "2";
    mocks.fetchMock.mockResolvedValue({
      ok: true,
      json: async () => ({ error: "Execution not found" }),
    });

    const promise = streamEndsWithoutTerminalEvent();
    await vi.advanceTimersByTimeAsync(200);
    const result = await promise;

    const refusals = mocks.logger.warn.mock.calls.filter(
      ([, msg]: [any, string]) =>
        msg === "Failed to fetch persisted execution status",
    );
    expect(refusals.length).toBeGreaterThanOrEqual(1);
    for (const [ctx] of refusals) {
      expect(ctx.error).toBe("Execution not found");
    }
    const lastEvent = result[result.length - 1];
    expect(lastEvent.event_type).toBe("ExecutionFailed");
    expect(lastEvent.reason).toContain("polling exhausted");
  });

  it("logs the actual error message when fetch fails, not an empty object", async () => {
    vi.useFakeTimers();
    const call = mockCall();
    mocks.executeAgentRpcMock.mockReturnValue(call);

    // fetch rejects with a plain Error — before the fix this logged `error: {}`
    mocks.fetchMock.mockRejectedValue(new Error("ECONNREFUSED"));

    process.env.AEGIS_EXECUTION_FALLBACK_MAX_RETRIES = "2";

    const { aegisRuntimeClient } = await import("./client.js");

    const promise = aegisRuntimeClient.executeAgent({
      agent_id: "agent-1",
      input: "plan",
      context_json: "{}",
      timeout_seconds: 300,
    });

    await callStarted();

    // Emit a non-terminal event so executionId is set, then end the stream
    call.emit("data", {
      event: "iteration_started",
      iteration_started: {
        execution_id: "exec-err",
        iteration_number: 1,
        started_at: "2026-04-09T00:00:00Z",
      },
    });
    call.emit("end");

    // Advance through all poll retries (2 retries with exponential backoff)
    await vi.advanceTimersByTimeAsync(200);

    const result = await promise;

    // Verify the error was logged as a readable string, not `{}`
    const warnCalls = mocks.logger.warn.mock.calls.filter(
      ([, msg]: [any, string]) =>
        msg === "Failed to fetch persisted execution status",
    );
    expect(warnCalls.length).toBeGreaterThanOrEqual(1);

    for (const [ctx] of warnCalls) {
      expect(ctx.error).toBe("ECONNREFUSED");
      expect(ctx.error).not.toEqual({});
    }

    // Verify we eventually settled with a failure (exhausted retries)
    const lastEvent = result[result.length - 1];
    expect(lastEvent.event_type).toBe("ExecutionFailed");
    expect(lastEvent.reason).toContain("polling exhausted");
  });

  it("stops polling after an explicit AEGIS_EXECUTION_FALLBACK_MAX_RETRIES and returns a failure result", async () => {
    vi.useFakeTimers();
    const call = mockCall();
    mocks.executeAgentRpcMock.mockReturnValue(call);

    // Persisted status always returns "running" (non-terminal)
    mocks.fetchMock.mockResolvedValue({
      ok: true,
      json: async () => ({ status: "Running" }),
    });

    process.env.AEGIS_EXECUTION_FALLBACK_MAX_RETRIES = "3";

    const { aegisRuntimeClient } = await import("./client.js");

    const promise = aegisRuntimeClient.executeAgent({
      agent_id: "agent-1",
      input: "plan",
      context_json: "{}",
      timeout_seconds: 300,
    });

    await callStarted();

    call.emit("data", {
      event: "iteration_completed",
      iteration_completed: {
        execution_id: "exec-bounded",
        iteration_number: 1,
        output: "partial",
        completed_at: "2026-04-09T00:00:00Z",
      },
    });
    call.emit("end");

    // Advance enough time for all retries + backoff to complete
    await vi.advanceTimersByTimeAsync(5000);

    const result = await promise;
    const lastEvent = result[result.length - 1];

    expect(lastEvent.event_type).toBe("ExecutionFailed");
    expect(lastEvent.reason).toContain("polling exhausted after 3 attempts");
    expect(lastEvent.execution_id).toBe("exec-bounded");

    // Verify fetch was called exactly 3 times (not indefinitely)
    expect(mocks.fetchMock).toHaveBeenCalledTimes(3);
  });
});

describe("AegisRuntimeClient.executeAgent: status polling runs to the run's deadline", () => {
  // The step's timeout plus 60 s: past it, the fallback settles the step
  // failed and asks the orchestrator to cancel the run.
  const START = new Date("2026-10-09T16:49:27.000Z");

  beforeEach(() => {
    vi.resetModules();
    vi.useFakeTimers();
    vi.setSystemTime(START);
    mocks.executeAgentRpcMock.mockReset();
    mocks.fetchMock.mockReset();
    mocks.runtimeCtorMock.mockReset();
    mocks.runtimeCtorMock.mockImplementation(function () {
      return {
        ExecuteAgent: mocks.executeAgentRpcMock,
        close: mocks.closeMock,
        waitForReady: mocks.waitForReadyMock,
      };
    });
    mocks.waitForReadyMock.mockReset();
    mocks.waitForReadyMock.mockImplementation(readyChannel);
    for (const fn of Object.values(mocks.logger)) {
      fn.mockReset();
    }
    vi.stubGlobal("fetch", mocks.fetchMock);
    process.env.AEGIS_EXECUTION_FALLBACK_IDLE_MS = "10";
    process.env.AEGIS_EXECUTION_FALLBACK_POLL_MS = "10";
    // A poll every second at most: 30 polls take about 30 s.
    process.env.AEGIS_EXECUTION_FALLBACK_MAX_POLL_MS = "1000";
    delete process.env.AEGIS_EXECUTION_FALLBACK_MAX_RETRIES;
    process.env.AEGIS_ORCHESTRATOR_URL = "http://orchestrator.test";
  });

  /** The orchestrator: the run's persisted status, and 200 to a cancel. */
  function orchestrator(status: () => string) {
    mocks.fetchMock.mockImplementation(
      async (_url: string, init?: { method?: string }) =>
        init?.method === "POST"
          ? { ok: true, status: 200 }
          : { ok: true, json: async () => ({ status: status() }) },
    );
  }

  const statusReads = () =>
    mocks.fetchMock.mock.calls.filter(([, init]) => !init?.method);
  const cancels = () =>
    mocks.fetchMock.mock.calls.filter(([, init]) => init?.method === "POST");

  async function start(
    request: Record<string, unknown>,
    hooks?: Record<string, unknown>,
  ) {
    const call = mockCall();
    mocks.executeAgentRpcMock.mockReturnValue(call);
    const { aegisRuntimeClient } = await import("./client.js");
    const promise = (
      aegisRuntimeClient.executeAgent as (
        request: unknown,
        hooks?: unknown,
      ) => Promise<Array<Record<string, unknown>>>
    )(
      {
        agent_id: "agent-1",
        input: "plan",
        context_json: "{}",
        tenant_id: "tenant-a",
        ...request,
      },
      hooks,
    );
    let result: Array<Record<string, unknown>> | undefined;
    void promise.then((events) => (result = events));
    await callStarted();
    return { call, promise, settled: () => result };
  }

  const iterationStarted = (n: number) => ({
    event: "iteration_started",
    iteration_started: { execution_id: "run-1", iteration_number: n },
  });

  it("keeps polling past 30 attempts while the deadline is ahead", async () => {
    orchestrator(() => "Running");
    const { call, settled } = await start({ timeout_seconds: 300 });
    call.emit("data", iterationStarted(1));

    await vi.advanceTimersByTimeAsync(200_000);

    expect(settled()).toBeUndefined();
    expect(statusReads().length).toBeGreaterThan(30);
    expect(cancels()).toHaveLength(0);
  });

  it("settles failed once the step's timeout plus 60 s has passed with no terminal event", async () => {
    orchestrator(() => "Running");
    const { call, settled } = await start({ timeout_seconds: 300 });
    call.emit("data", iterationStarted(1));

    await vi.advanceTimersByTimeAsync(359_000);
    expect(settled()).toBeUndefined();

    await vi.advanceTimersByTimeAsync(2_000);
    const events = settled();
    expect(events?.at(-1)).toMatchObject({
      event_type: "ExecutionFailed",
      execution_id: "run-1",
    });
    expect(events?.at(-1)?.reason).toContain(
      "Execution status polling exhausted at the run's deadline 2026-10-09T16:55:27.000Z (the step's timeout of 300 s plus 60 s)",
    );
  });

  it("asks the orchestrator once to cancel the run when it settles at the deadline", async () => {
    orchestrator(() => "Running");
    const { call, promise } = await start({ timeout_seconds: 300 });
    call.emit("data", iterationStarted(1));

    await vi.advanceTimersByTimeAsync(361_000);
    await promise;
    await vi.advanceTimersByTimeAsync(60_000);

    expect(cancels()).toEqual([
      [
        "http://orchestrator.test/v1/executions/run-1/cancel",
        {
          method: "POST",
          headers: {
            Authorization: "Bearer test-token",
            "X-Tenant-Id": "tenant-a",
          },
        },
      ],
    ]);
  });

  it("settles at once with no cancel when a terminal event arrives during the polling", async () => {
    orchestrator(() => "Running");
    const { call, settled } = await start({ timeout_seconds: 300 });
    call.emit("data", iterationStarted(1));

    await vi.advanceTimersByTimeAsync(100_000);
    expect(settled()).toBeUndefined();
    call.emit("data", {
      event: "execution_completed",
      execution_completed: {
        execution_id: "run-1",
        final_output: "recorded",
        total_iterations: 1,
      },
    });
    await vi.advanceTimersByTimeAsync(0);

    expect(settled()?.at(-1)).toMatchObject({
      event_type: "ExecutionCompleted",
      final_output: "recorded",
    });
    const readsAtSettle = statusReads().length;
    await vi.advanceTimersByTimeAsync(400_000);
    expect(statusReads()).toHaveLength(readsAtSettle);
    expect(cancels()).toHaveLength(0);
  });

  it("waits out a clerk's quiet 10-minute iterations to its 1,800 s run's own end (run c9995957)", async () => {
    // Run 36b78341's RECORD step: the clerk c9995957 began at 16:49:27Z, its
    // iterations failed at 16:59:45Z and 17:09:52Z with nothing on the stream
    // between, and the orchestrator failed it at its 1,800 s limit, 17:19:27Z.
    // The step failed at 17:02:02Z, after 30 polls, with the run left running.
    process.env.AEGIS_EXECUTION_FALLBACK_MAX_POLL_MS = "30000";
    const runEnd = START.getTime() + 1_800_000;
    orchestrator(() => (Date.now() >= runEnd ? "Failed" : "Running"));
    const upstream =
      'HTTP 502 Bad Gateway — {"error":"upstream_network: Network error: upstream timeout after 300s"}';
    const iterationFailed = (n: number) => ({
      event: "iteration_failed",
      iteration_failed: {
        execution_id: "run-1",
        iteration_number: n,
        error: { message: `Try ${n}: ${upstream}` },
      },
    });

    // The Agent state's activity runs 1,800 s plus 60 s.
    const { call, settled } = await start({}, { stepTimeoutMs: 1_860_000 });
    call.emit("data", iterationStarted(1));
    await vi.advanceTimersByTimeAsync(618_000);
    call.emit("data", iterationFailed(1));
    call.emit("data", iterationStarted(2));
    await vi.advanceTimersByTimeAsync(607_000);
    call.emit("data", iterationFailed(2));
    call.emit("data", iterationStarted(3));

    // 17:02:02Z, where the step failed, and on to just before the run's end.
    await vi.advanceTimersByTimeAsync(574_000);
    expect(settled()).toBeUndefined();

    await vi.advanceTimersByTimeAsync(31_000);
    expect(settled()?.at(-1)).toMatchObject({
      event_type: "ExecutionFailed",
      execution_id: "run-1",
      reason: `Try 2: ${upstream}`,
    });
    expect(cancels()).toHaveLength(0);
  });

  it("refuses a call that names no step timeout, before any run starts", async () => {
    const { aegisRuntimeClient } = await import("./client.js");

    await expect(
      aegisRuntimeClient.executeAgent({
        agent_id: "agent-1",
        input: "plan",
        context_json: "{}",
      }),
    ).rejects.toThrow(
      "ExecuteAgent needs the step's timeout (hooks.stepTimeoutMs or timeout_seconds) to bound its status polling",
    );
    expect(mocks.executeAgentRpcMock).not.toHaveBeenCalled();
  });
});

describe("AegisRuntimeClient.executeContainerRun", () => {
  beforeEach(() => {
    vi.resetModules();
    mocks.runtimeCtorMock.mockReset();
    for (const fn of Object.values(mocks.logger)) {
      fn.mockReset();
    }
  });

  it("returns duration_ms as a number, not a string (proto uint64 coercion)", async () => {
    const executeContainerRunMock = vi.fn();
    mocks.runtimeCtorMock.mockImplementation(function () {
      return {
        ExecuteContainerRun: executeContainerRunMock,
        close: mocks.closeMock,
        waitForReady: readyChannel,
      };
    });

    // Simulate the gRPC response with duration_ms as a number
    // (longs: Number ensures proto-loader returns uint64 as Number, not String)
    executeContainerRunMock.mockImplementation(
      (_req: any, _meta: any, cb: any) => {
        cb(null, {
          exit_code: 0,
          stdout: "ok",
          stderr: "",
          duration_ms: 1033,
          attempts: 1,
        });
      },
    );

    const { aegisRuntimeClient } = await import("./client.js");

    const result = await aegisRuntimeClient.executeContainerRun({
      execution_id: "exec-1",
      state_name: "build",
      name: "build-step",
      image: "node:20",
      command: ["echo", "hello"],
      env: {},
      workdir: "/app",
      volumes: [],
      resources: undefined,
      registry_credentials: undefined,
      shell: false,
      max_attempts: 1,
      security_context_name: undefined,
    });

    expect(result.duration_ms).toBe(1033);
    expect(typeof result.duration_ms).toBe("number");
  });

  // EXECUTE_TESTS of run ec3f9b6b: core reads a service account's step in the
  // tenant `x-tenant-id` or the request's `tenant_id` names, else its own.
  it("sends the run's tenant as x-tenant-id and as the request's tenant_id", async () => {
    const executeContainerRunMock = vi.fn((_req: any, _meta: any, cb: any) => {
      cb(null, {
        exit_code: 0,
        stdout: "",
        stderr: "",
        duration_ms: 1,
        attempts: 1,
      });
    });
    mocks.runtimeCtorMock.mockImplementation(function () {
      return {
        ExecuteContainerRun: executeContainerRunMock,
        close: mocks.closeMock,
        waitForReady: readyChannel,
      };
    });

    const { aegisRuntimeClient } = await import("./client.js");
    await aegisRuntimeClient.executeContainerRun({
      execution_id: "exec-1",
      state_name: "EXECUTE_TESTS",
      name: "EXECUTE_TESTS",
      image: "alpine:3.20",
      command: ["true"],
      volumes: [
        {
          name: "repository",
          mount_path: "/workspace/repository",
          read_only: false,
        },
      ],
      workflow_execution_id: "exec-1",
      tenant_id: "u-test",
    });

    const [request, meta] = executeContainerRunMock.mock.calls[0];
    const tenantHeader = (meta.entries as Array<[string, string]>)
      .filter(([key]) => key === "x-tenant-id")
      .map(([, value]) => value);
    expect(tenantHeader).toEqual(["u-test"]);
    expect(request.tenant_id).toBe("u-test");
  });

  it("names the tenant whose patterns are asked for or stored", async () => {
    const answers = vi.fn((_req: any, _meta: any, cb: any) => {
      cb(null, { patterns: [], pattern_id: "p-1" });
    });
    mocks.runtimeCtorMock.mockImplementation(function () {
      return {
        QueryCortexPatterns: answers,
        StoreCortexPattern: answers,
        close: mocks.closeMock,
        waitForReady: readyChannel,
      };
    });

    const { aegisRuntimeClient } = await import("./client.js");
    await aegisRuntimeClient.queryCortexPatterns({
      error_signature: "e",
      tenant_id: "u-test",
    });
    await aegisRuntimeClient.storeCortexPattern({
      error_signature: "e",
      solution_approach: "a",
      tenant_id: "u-test",
    });

    expect(answers).toHaveBeenCalledTimes(2);
    for (const [request, meta] of answers.mock.calls) {
      expect(request.tenant_id).toBe("u-test");
      expect(meta.entries).toContainEqual(["x-tenant-id", "u-test"]);
    }
  });

  it("sends no tenant header when the request names no tenant", async () => {
    const executeContainerRunMock = vi.fn((_req: any, _meta: any, cb: any) => {
      cb(null, {
        exit_code: 0,
        stdout: "",
        stderr: "",
        duration_ms: 1,
        attempts: 1,
      });
    });
    mocks.runtimeCtorMock.mockImplementation(function () {
      return {
        ExecuteContainerRun: executeContainerRunMock,
        close: mocks.closeMock,
        waitForReady: readyChannel,
      };
    });

    const { aegisRuntimeClient } = await import("./client.js");
    const step = {
      execution_id: "exec-1",
      state_name: "BUILD",
      name: "BUILD",
      image: "node:24",
      command: ["npm", "test"],
    };
    await aegisRuntimeClient.executeContainerRun(step);
    await aegisRuntimeClient.executeContainerRun(step, "run-1/7");

    const [, meta] = executeContainerRunMock.mock.calls[0];
    expect(meta.entries).toEqual([["authorization", "Bearer test-token"]]);
    // The step's call, where the caller names one (zaru ITEM-1946).
    const [, called] = executeContainerRunMock.mock.calls[1];
    expect(called.entries).toEqual([
      ["authorization", "Bearer test-token"],
      ["x-aegis-step-call", "run-1/7"],
    ]);

    // What is left of the step's own time, where the caller names its end.
    const now = vi.spyOn(Date, "now").mockReturnValue(1_000_000);
    try {
      for (const endsAt of [1_090_000, 999_000]) {
        await aegisRuntimeClient.executeContainerRun(
          step,
          undefined,
          undefined,
          endsAt,
        );
      }
    } finally {
      now.mockRestore();
    }
    const left = executeContainerRunMock.mock.calls
      .slice(2)
      .map(([, sent]) => sent.entries.at(-1));
    expect(left).toEqual([
      ["x-aegis-step-ends-in-ms", "90000"],
      ["x-aegis-step-ends-in-ms", "0"],
    ]);
  });
});

describe("AegisRuntimeClient's channel", () => {
  beforeEach(() => {
    vi.resetModules();
    mocks.runtimeCtorMock.mockReset();
    mocks.runtimeCtorMock.mockImplementation(function () {
      return {
        ExecuteAgent: mocks.executeAgentRpcMock,
        close: mocks.closeMock,
        waitForReady: mocks.waitForReadyMock,
      };
    });
    mocks.executeAgentRpcMock.mockReset();
    mocks.waitForReadyMock.mockReset();
    mocks.waitForReadyMock.mockImplementation(readyChannel);
    for (const fn of Object.values(mocks.logger)) {
      fn.mockReset();
    }
  });

  it("pings the orchestrator with or without calls, and bounds reconnection and re-resolution", async () => {
    await import("./client.js");

    expect(mocks.runtimeCtorMock).toHaveBeenCalledWith(
      "runtime:50051",
      "insecure-creds",
      {
        "grpc.keepalive_time_ms": 10_000,
        "grpc.keepalive_timeout_ms": 5_000,
        "grpc.keepalive_permit_without_calls": 1,
        "grpc.max_reconnect_backoff_ms": 5_000,
        "grpc.dns_min_time_between_resolutions_ms": 5_000,
        "grpc.use_local_subchannel_pool": 1,
      },
    );
  });

  it("fails a call as UNAVAILABLE, naming the method, when no connection comes within the connect timeout", async () => {
    mocks.waitForReadyMock.mockImplementation(
      (_deadline: number, callback: (error?: Error) => void) =>
        callback(new Error("Failed to connect before the deadline")),
    );
    const { aegisRuntimeClient } = await import("./client.js");

    const error = await aegisRuntimeClient
      .executeAgent({
        agent_id: "a",
        input: "i",
        context_json: "{}",
        timeout_seconds: 300,
      })
      .catch((e: unknown) => e);

    expect(error).toMatchObject({
      code: 14,
      message:
        "14 UNAVAILABLE: ExecuteAgent: no connection to the orchestrator at runtime:50051 within 60000 ms (Failed to connect before the deadline)",
    });
    expect(mocks.executeAgentRpcMock).not.toHaveBeenCalled();
    const [deadline] = mocks.waitForReadyMock.mock.calls[0];
    expect(deadline - Date.now()).toBeGreaterThan(59_000);
  });
});

describe("a settled executeAgent call", () => {
  beforeEach(() => {
    vi.resetModules();
    vi.useRealTimers();
    mocks.runtimeCtorMock.mockReset();
    mocks.runtimeCtorMock.mockImplementation(function () {
      return {
        ExecuteAgent: mocks.executeAgentRpcMock,
        close: mocks.closeMock,
        waitForReady: mocks.waitForReadyMock,
      };
    });
    mocks.executeAgentRpcMock.mockReset();
    mocks.waitForReadyMock.mockReset();
    mocks.waitForReadyMock.mockImplementation(readyChannel);
    mocks.fetchMock.mockReset();
    for (const fn of Object.values(mocks.logger)) {
      fn.mockReset();
    }
    vi.stubGlobal("fetch", mocks.fetchMock);
    process.env.AEGIS_EXECUTION_FALLBACK_IDLE_MS = "10";
    process.env.AEGIS_EXECUTION_FALLBACK_POLL_MS = "10";
    process.env.AEGIS_EXECUTION_FALLBACK_MAX_RETRIES = "2";
    process.env.AEGIS_ORCHESTRATOR_URL = "http://orchestrator.test";
  });

  const lateTransportError = () =>
    Object.assign(
      new Error(
        "13 INTERNAL: Received RST_STREAM with code 2 triggered by internal client error: read EHOSTUNREACH",
      ),
      { code: 13 },
    );

  async function start() {
    const call = mockCall();
    mocks.executeAgentRpcMock.mockReturnValue(call);
    const { aegisRuntimeClient } = await import("./client.js");
    const promise = aegisRuntimeClient.executeAgent({
      agent_id: "agent-1",
      input: "plan",
      context_json: "{}",
      timeout_seconds: 300,
    });
    await vi.waitFor(() =>
      expect(mocks.executeAgentRpcMock).toHaveBeenCalled(),
    );
    return { call, promise };
  }

  it("is cancelled and swallows a later error when its terminal event settled it", async () => {
    const { call, promise } = await start();
    call.emit("data", {
      event: "execution_completed",
      execution_completed: { execution_id: "exec-t", final_output: "done" },
    });
    await promise;

    expect(call.cancel).toHaveBeenCalledTimes(1);
    expect(() => call.emit("error", lateTransportError())).not.toThrow();
  });

  it("is cancelled and swallows a later error when status polling settled it", async () => {
    mocks.fetchMock.mockResolvedValue({
      ok: true,
      json: async () => ({ status: "Running" }),
    });
    const { call, promise } = await start();
    call.emit("data", {
      event: "iteration_started",
      iteration_started: { execution_id: "exec-p", iteration_number: 1 },
    });
    const events = await promise;

    expect(events.at(-1)?.reason).toBe(
      "Execution status polling exhausted after 2 attempts",
    );
    expect(call.cancel).toHaveBeenCalledTimes(1);
    expect(() => call.emit("error", lateTransportError())).not.toThrow();
  });

  it("is cancelled and swallows a later error when its error path settled it", async () => {
    mocks.fetchMock.mockResolvedValue({
      ok: true,
      json: async () => ({ status: "Running" }),
    });
    const { call, promise } = await start();
    call.emit("data", {
      event: "iteration_started",
      iteration_started: { execution_id: "exec-e", iteration_number: 1 },
    });
    call.emit(
      "error",
      Object.assign(new Error("14 UNAVAILABLE"), { code: 14 }),
    );
    await expect(promise).rejects.toThrow("14 UNAVAILABLE");

    expect(call.cancel).toHaveBeenCalledTimes(1);
    expect(() => call.emit("error", lateTransportError())).not.toThrow();
  });
});

describe("AegisRuntimeClient.executeAgent: the run's id and the caller's end", () => {
  beforeEach(() => {
    vi.resetModules();
    vi.useRealTimers();
    mocks.runtimeCtorMock.mockReset();
    mocks.runtimeCtorMock.mockImplementation(function () {
      return {
        ExecuteAgent: mocks.executeAgentRpcMock,
        close: mocks.closeMock,
        waitForReady: mocks.waitForReadyMock,
      };
    });
    mocks.executeAgentRpcMock.mockReset();
    mocks.waitForReadyMock.mockReset();
    mocks.waitForReadyMock.mockImplementation(readyChannel);
    mocks.fetchMock.mockReset();
    for (const fn of Object.values(mocks.logger)) {
      fn.mockReset();
    }
    vi.stubGlobal("fetch", mocks.fetchMock);
    process.env.AEGIS_EXECUTION_FALLBACK_IDLE_MS = "10";
    process.env.AEGIS_EXECUTION_FALLBACK_POLL_MS = "10";
    process.env.AEGIS_EXECUTION_FALLBACK_MAX_RETRIES = "2";
    process.env.AEGIS_ORCHESTRATOR_URL = "http://orchestrator.test";
  });

  async function start(hooks?: Record<string, unknown>) {
    const call = mockCall();
    mocks.executeAgentRpcMock.mockReturnValue(call);
    const { aegisRuntimeClient } = await import("./client.js");
    const promise = (
      aegisRuntimeClient.executeAgent as (
        request: unknown,
        hooks?: unknown,
      ) => Promise<unknown[]>
    )(
      {
        agent_id: "agent-1",
        input: "plan",
        context_json: "{}",
        timeout_seconds: 300,
      },
      hooks,
    );
    await vi.waitFor(() =>
      expect(mocks.executeAgentRpcMock).toHaveBeenCalled(),
    );
    return { call, promise };
  }

  // The orchestrator sends ExecutionStarted before it has made the run, with
  // an execution_id no read can find (server.rs, execute_agent).
  const executionStarted = {
    event: "execution_started",
    execution_started: {
      execution_id: "placeholder-id",
      agent_id: "agent-1",
      started_at: "2026-10-09T05:41:20Z",
    },
  };

  it("never reads the run's status by ExecutionStarted's placeholder id", async () => {
    mocks.fetchMock.mockResolvedValue({
      ok: false,
      status: 404,
      json: async () => ({ error: "Execution not found" }),
    });
    const { call, promise } = await start();
    call.emit("data", executionStarted);
    call.emit("end");

    await expect(promise).rejects.toThrow(
      "ExecuteAgent stream ended before the run's execution id arrived",
    );
    expect(mocks.fetchMock).not.toHaveBeenCalledWith(
      "http://orchestrator.test/v1/executions/placeholder-id",
      expect.anything(),
    );
  });

  it("tells its caller when the run has begun and the run's own id", async () => {
    const onRunBegun = vi.fn();
    const onRunId = vi.fn();
    const { call, promise } = await start({ onRunBegun, onRunId });

    call.emit("data", executionStarted);
    expect(onRunBegun).toHaveBeenCalledTimes(1);
    expect(onRunId).not.toHaveBeenCalled();

    call.emit("data", {
      event: "iteration_started",
      iteration_started: { execution_id: "run-1", iteration_number: 1 },
    });
    call.emit("data", {
      event: "execution_completed",
      execution_completed: { execution_id: "run-1", final_output: "done" },
    });
    await promise;

    expect(onRunId).toHaveBeenCalledTimes(1);
    expect(onRunId).toHaveBeenCalledWith("run-1");
  });

  it("ends the stream and rejects when its caller aborts", async () => {
    const controller = new AbortController();
    const { call, promise } = await start({ signal: controller.signal });
    const settled = promise.catch((error: Error) => error);
    call.emit("data", {
      event: "iteration_started",
      iteration_started: { execution_id: "run-1", iteration_number: 1 },
    });

    controller.abort();

    expect(call.cancel).toHaveBeenCalledTimes(1);
    expect(((await settled) as Error).message).toBe(
      "ExecuteAgent stream ended by the caller before the run's end (execution run-1)",
    );
  });
});

describe("cancelAgentExecution", () => {
  beforeEach(() => {
    vi.resetModules();
    mocks.fetchMock.mockReset();
    vi.stubGlobal("fetch", mocks.fetchMock);
    process.env.AEGIS_ORCHESTRATOR_URL = "http://orchestrator.test";
  });

  it("asks the orchestrator to cancel the run in the run's tenant", async () => {
    mocks.fetchMock.mockResolvedValue({ ok: true, status: 200 });
    const client = (await import("./client.js")) as Record<string, unknown>;
    const cancel = client.cancelAgentExecution as (
      executionId: string,
      tenantId?: string,
    ) => Promise<void>;

    await cancel("run-1", "tenant-a");

    expect(mocks.fetchMock).toHaveBeenCalledWith(
      "http://orchestrator.test/v1/executions/run-1/cancel",
      {
        method: "POST",
        headers: {
          Authorization: "Bearer test-token",
          "X-Tenant-Id": "tenant-a",
        },
      },
    );
  });

  it("throws when the orchestrator refuses the cancel", async () => {
    mocks.fetchMock.mockResolvedValue({ ok: false, status: 403 });
    const client = (await import("./client.js")) as Record<string, unknown>;
    const cancel = client.cancelAgentExecution as (
      executionId: string,
      tenantId?: string,
    ) => Promise<void>;

    await expect(cancel("run-1", "tenant-a")).rejects.toThrow(
      "The orchestrator refused to cancel execution run-1 (HTTP 403)",
    );
  });
});

// gate015's run 8915d900: the panel's judge belonged to the person's own
// workspace, the worker asked for its verdict with no tenant named, and core
// looked for the judge among the worker's own agents.
describe("AegisRuntimeClient.validateWithJudges", () => {
  beforeEach(() => {
    vi.resetModules();
    mocks.runtimeCtorMock.mockReset();
    mocks.metadataAddMock.mockReset();
    for (const fn of Object.values(mocks.logger)) {
      fn.mockReset();
    }
  });

  const verdict = {
    score: 0.9,
    confidence: 0.9,
    binary_valid: true,
    reasoning: "",
    individual_results: [],
  };

  function runtimeWith(rpc: ReturnType<typeof vi.fn>) {
    mocks.runtimeCtorMock.mockImplementation(function () {
      return {
        ValidateWithJudges: rpc,
        close: mocks.closeMock,
        waitForReady: readyChannel,
      };
    });
  }

  it("asks for the verdict in the run's tenant", async () => {
    const rpc = vi.fn((_req: any, _meta: any, cb: any) => cb(null, verdict));
    runtimeWith(rpc);

    const { aegisRuntimeClient } = await import("./client.js");
    const answer = await aegisRuntimeClient.validateWithJudges(
      { output: "the work", judges: [{ agent_id: "my-judge" }] },
      "tenant-a",
    );

    expect(rpc).toHaveBeenCalledTimes(1);
    expect(rpc.mock.calls[0][1].entries).toEqual([
      ["authorization", "Bearer test-token"],
      ["x-tenant-id", "tenant-a"],
    ]);
    expect(answer).toEqual(verdict);
  });

  it("sends no tenant header when the run names no tenant", async () => {
    const rpc = vi.fn((_req: any, _meta: any, cb: any) => cb(null, verdict));
    runtimeWith(rpc);

    const { aegisRuntimeClient } = await import("./client.js");
    await aegisRuntimeClient.validateWithJudges({
      output: "the work",
      judges: [{ agent_id: "my-judge" }],
    });

    expect(rpc.mock.calls[0][1].entries).toEqual([
      ["authorization", "Bearer test-token"],
    ]);
  });
});

describe("AegisRuntimeClient.runRepositoryAction", () => {
  beforeEach(() => {
    vi.resetModules();
    mocks.runtimeCtorMock.mockReset();
    mocks.metadataAddMock.mockReset();
    for (const fn of Object.values(mocks.logger)) {
      fn.mockReset();
    }
  });

  function runtimeWith(rpc: ReturnType<typeof vi.fn>) {
    mocks.runtimeCtorMock.mockImplementation(function () {
      return {
        RunRepositoryAction: rpc,
        close: mocks.closeMock,
        waitForReady: readyChannel,
      };
    });
  }

  it("calls RunRepositoryAction with the request, the token and the run's tenant", async () => {
    const rpc = vi.fn((_req: any, _meta: any, cb: any) => {
      cb(null, {
        commit_sha: "abc1234",
        branch: "aegis/run-exec-1",
        ref: "main",
      });
    });
    runtimeWith(rpc);

    const { aegisRuntimeClient } = await import("./client.js");
    const answer = await aegisRuntimeClient.runRepositoryAction(
      {
        workflow_execution_id: "exec-1",
        action: "commit",
        message: "the-forge: name the judge",
      },
      "tenant-a",
    );

    expect(rpc).toHaveBeenCalledTimes(1);
    expect(rpc.mock.calls[0][0]).toEqual({
      workflow_execution_id: "exec-1",
      action: "commit",
      message: "the-forge: name the judge",
    });
    expect(rpc.mock.calls[0][1].entries).toEqual([
      ["authorization", "Bearer test-token"],
      ["x-tenant-id", "tenant-a"],
    ]);
    expect(answer).toEqual({
      commit_sha: "abc1234",
      branch: "aegis/run-exec-1",
      ref: "main",
    });
  });

  it("sends no tenant header when the run names no tenant", async () => {
    const rpc = vi.fn((_req: any, _meta: any, cb: any) => {
      cb(null, { branch: "b", ref: "main", diff: "+x" });
    });
    runtimeWith(rpc);

    const { aegisRuntimeClient } = await import("./client.js");
    await aegisRuntimeClient.runRepositoryAction({
      workflow_execution_id: "exec-1",
      action: "diff",
    });

    expect(rpc.mock.calls[0][1].entries).toEqual([
      ["authorization", "Bearer test-token"],
    ]);
  });

  it("rejects with the transport's error", async () => {
    const rpc = vi.fn((_req: any, _meta: any, cb: any) => {
      cb(new Error("NOT_FOUND: workflow execution"), undefined);
    });
    runtimeWith(rpc);

    const { aegisRuntimeClient } = await import("./client.js");
    await expect(
      aegisRuntimeClient.runRepositoryAction({
        workflow_execution_id: "exec-1",
        action: "land",
      }),
    ).rejects.toThrow("NOT_FOUND: workflow execution");
  });
});

describe("AegisRuntimeClient.runImageGenerate", () => {
  beforeEach(() => {
    vi.resetModules();
    mocks.runtimeCtorMock.mockReset();
    mocks.metadataAddMock.mockReset();
    for (const fn of Object.values(mocks.logger)) {
      fn.mockReset();
    }
  });

  function runtimeWith(rpc: ReturnType<typeof vi.fn>) {
    mocks.runtimeCtorMock.mockImplementation(function () {
      return {
        RunImageGenerate: rpc,
        close: mocks.closeMock,
        waitForReady: readyChannel,
      };
    });
  }

  const file = {
    volume_id: "vol-run-1",
    path: "generated/1.png",
    content_type: "image/png",
    size_bytes: 897323,
  };

  it("calls RunImageGenerate with the request, the token and the run's tenant", async () => {
    const rpc = vi.fn((_req: any, _meta: any, cb: any) => {
      cb(null, { files: [file] });
    });
    runtimeWith(rpc);

    const { aegisRuntimeClient } = await import("./client.js");
    const answer = await aegisRuntimeClient.runImageGenerate(
      {
        workflow_execution_id: "exec-1",
        prompt: "a monkey reading",
        count: 2,
      },
      "tenant-a",
    );

    expect(rpc).toHaveBeenCalledTimes(1);
    expect(rpc.mock.calls[0][0]).toEqual({
      workflow_execution_id: "exec-1",
      prompt: "a monkey reading",
      count: 2,
    });
    expect(rpc.mock.calls[0][1].entries).toEqual([
      ["authorization", "Bearer test-token"],
      ["x-tenant-id", "tenant-a"],
    ]);
    expect(answer).toEqual({ files: [file] });
  });

  it("sends no tenant header when the run names no tenant", async () => {
    const rpc = vi.fn((_req: any, _meta: any, cb: any) => {
      cb(null, {
        files: [],
        sentence: "this node has no image generation model",
      });
    });
    runtimeWith(rpc);

    const { aegisRuntimeClient } = await import("./client.js");
    await aegisRuntimeClient.runImageGenerate({
      workflow_execution_id: "exec-1",
      prompt: "a monkey",
    });

    expect(rpc.mock.calls[0][1].entries).toEqual([
      ["authorization", "Bearer test-token"],
    ]);
  });

  it("rejects with the transport's error", async () => {
    const rpc = vi.fn((_req: any, _meta: any, cb: any) => {
      cb(new Error("NOT_FOUND: workflow execution"), undefined);
    });
    runtimeWith(rpc);

    const { aegisRuntimeClient } = await import("./client.js");
    await expect(
      aegisRuntimeClient.runImageGenerate({
        workflow_execution_id: "exec-1",
        prompt: "a monkey",
      }),
    ).rejects.toThrow("NOT_FOUND: workflow execution");
  });
});

describe("AegisRuntimeClient.runImageBuild", () => {
  beforeEach(() => {
    vi.resetModules();
    mocks.runtimeCtorMock.mockReset();
    mocks.metadataAddMock.mockReset();
    for (const fn of Object.values(mocks.logger)) {
      fn.mockReset();
    }
  });

  function runtimeWith(rpc: ReturnType<typeof vi.fn>) {
    mocks.runtimeCtorMock.mockImplementation(function () {
      return {
        RunImageBuild: rpc,
        close: mocks.closeMock,
        waitForReady: readyChannel,
      };
    });
  }

  const request = {
    workflow_execution_id: "exec-1",
    state_name: "APP_IMAGE",
    name: "app",
    source: { tree: "repos/nuclear-notes", revision: "8139" },
    context: ".",
    file: "apps/web/Dockerfile",
    platforms: [],
    build_args: {},
    destination: "nuclear-notes/app",
    timeout: "900s",
  };

  it("calls RunImageBuild with the request, the token and the run's tenant", async () => {
    const built = {
      outcome: "IMAGE_BUILD_OUTCOME_BUILT",
      image: `sha256:${"c".repeat(64)}`,
      node_id: "node-1",
      duration_ms: 1200,
      log: "",
    };
    const rpc = vi.fn((_req: any, _meta: any, cb: any) => {
      cb(null, built);
    });
    runtimeWith(rpc);

    const { aegisRuntimeClient } = await import("./client.js");
    const answer = await aegisRuntimeClient.runImageBuild(request, "tenant-a");

    expect(rpc).toHaveBeenCalledTimes(1);
    expect(rpc.mock.calls[0][0]).toEqual(request);
    expect(rpc.mock.calls[0][1].entries).toEqual([
      ["authorization", "Bearer test-token"],
      ["x-tenant-id", "tenant-a"],
    ]);
    expect(answer).toEqual(built);
  });

  it("rejects with the transport's error", async () => {
    const rpc = vi.fn((_req: any, _meta: any, cb: any) => {
      cb(new Error("UNAVAILABLE: orchestrator"), undefined);
    });
    runtimeWith(rpc);

    const { aegisRuntimeClient } = await import("./client.js");
    await expect(aegisRuntimeClient.runImageBuild(request)).rejects.toThrow(
      "UNAVAILABLE: orchestrator",
    );
  });

  it("cancels its call when the signal aborts", async () => {
    let answer: (error: Error) => void = () => {};
    const call = {
      cancel: vi.fn(() =>
        answer(new Error("1 CANCELLED: Cancelled on client")),
      ),
    };
    const rpc = vi.fn((_req: any, _meta: any, cb: any) => {
      answer = (error) => cb(error, undefined);
      return call;
    });
    runtimeWith(rpc);

    const { aegisRuntimeClient } = await import("./client.js");
    const cancelling = new AbortController();
    const build = aegisRuntimeClient.runImageBuild(
      request,
      "tenant-a",
      cancelling.signal,
    );
    await vi.waitFor(() => expect(rpc).toHaveBeenCalledTimes(1));
    cancelling.abort();

    await expect(build).rejects.toThrow("CANCELLED");
    expect(call.cancel).toHaveBeenCalledTimes(1);
  });

  it("asks for no build once the signal has aborted", async () => {
    const rpc = vi.fn();
    runtimeWith(rpc);

    const { aegisRuntimeClient } = await import("./client.js");
    await expect(
      aegisRuntimeClient.runImageBuild(
        request,
        "tenant-a",
        AbortSignal.abort(new Error("the state is over")),
      ),
    ).rejects.toThrow("the state is over");
    expect(rpc).not.toHaveBeenCalled();
  });
});
