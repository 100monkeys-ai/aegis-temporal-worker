import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import type { TemporalWorkflowDefinition } from "../types.js";

const { activityMocks, terminalActivityMocks, executeAgentRpcMock } =
  vi.hoisted(() => {
    // A panel's activity has one attempt; it is the same mock either way.
    const executeParallelAgentsActivity = vi.fn();
    // A host action has one attempt; entering a deploy environment, which
    // asks through the same activity, is retried.
    const runHostActionActivity = vi.fn();
    return {
      activityMocks: {
        executeAgentActivity: vi.fn(),
        validateOutputActivity: vi.fn(),
        executeParallelAgentsActivity,
        storeTrajectoryPatternActivity: vi.fn(),
        fetchWorkflowDefinition: vi.fn(),
        publishEventActivity: vi.fn(),
        executeContainerRunActivity: vi.fn(),
        executeParallelContainerRunActivity: vi.fn(),
        startStateServicesActivity: vi.fn(),
        stopStateServicesActivity: vi.fn(),
        takeStepRoomActivity: vi.fn(),
        giveBackStepRoomActivity: vi.fn(),
        executeOutputHandlerActivity: vi.fn(),
        runRepositoryActionActivity: vi.fn(),
        runImageGenerateActivity: vi.fn(),
        runImageBuildActivity: vi.fn(),
        chooseBuildHostActivity: vi.fn(),
        chooseStateNodeActivity: vi.fn(),
        createEphemeralWorkspaceActivity: vi.fn(),
        destroyWorkspaceVolumeActivity: vi.fn(),
        // A gated host action's approval wait: polling only, so retried.
        awaitHostActionApprovalActivity: vi.fn(),
        runHostActionActivity,
      },
      terminalActivityMocks: {
        executeAgentActivity: vi.fn(),
        executeParallelAgentsActivity,
        runHostActionActivity,
      },
      executeAgentRpcMock: vi.fn(),
    };
  });

/**
 * The workflow's durable timer; it resolves at once in these tests, in a later
 * workflow task, as a timer that ends begins one.
 */
const { sleepMock } = vi.hoisted(() => ({
  sleepMock: vi.fn(async (_ms: number | string) => {
    historyModel.historyLength += 5;
  }),
}));

/**
 * The run's own limit (ADR-015, Update of 2026-12-23): the timer the run
 * starts with, in milliseconds. It is reached only when a test says so.
 */
const { runLimit } = vi.hoisted(() => ({
  runLimit: {
    waits: [] as number[],
    reach: undefined as (() => void) | undefined,
  },
}));

/** The agent's run limit as the workflow reads it; 1,800 s unless a test says otherwise. */
const { agentRunLimitSecondsMock } = vi.hoisted(() => ({
  agentRunLimitSecondsMock: vi.fn(async () => 1800),
}));

vi.mock("../activities/index.js", () => activityMocks);

vi.mock("../activities/workflow-activities.js", () => ({
  fetchWorkflowDefinition: vi.fn(),
}));

vi.mock("../grpc/client.js", () => ({
  cancelAgentExecution: vi.fn(),
  aegisRuntimeClient: {
    executeAgent: executeAgentRpcMock,
    validateWithJudges: vi.fn(),
    storeTrajectoryPattern: vi.fn(),
    executeContainerRun: vi.fn(),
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

/** Each cancel of a state's scope: a step cut at its state's bound. */
const { scopeCancels } = vi.hoisted(() => ({
  scopeCancels: [] as boolean[],
}));

/**
 * Temporal's cancellation as the tests model it (ITEM-104): once a test
 * marks the run's scope cancelled, an activity it schedules outside
 * `CancellationScope.nonCancellable` is refused, as Temporal refuses it.
 */
const { cancellationModel } = vi.hoisted(() => ({
  cancellationModel: { rootCancelled: false, nonCancellableDepth: 0 },
}));

/**
 * Temporal's `patched` as the tests model it: false for a mark of a visit the
 * run made on a worker that did not have the change yet.
 */
const { patchModel } = vi.hoisted(() => ({
  patchModel: {
    passedBefore: new Set<string>(),
    asked: undefined as ((mark: string) => void) | undefined,
  },
}));

/** The run's history as Temporal tells its size. */
const { historyModel } = vi.hoisted(() => ({
  historyModel: { historyLength: 3, historySize: 0 },
}));

/** The concurrency group mutex as the run reaches it (ADR-050 E4). */
const { groupMocks } = vi.hoisted(() => ({
  groupMocks: {
    startChild: vi.fn(),
    executeChild: vi.fn(),
    externalSignal: vi.fn(),
  },
}));

/** Each activity the workflow takes from a proxy, with that proxy's options. */
const { activityProxyReads } = vi.hoisted(() => ({
  activityProxyReads: [] as Array<{ activity: string; options: unknown }>,
}));

vi.mock("@temporalio/workflow", () => ({
  proxyActivities: vi.fn(
    (options?: { retry?: { maximumAttempts?: number } }) =>
      new Proxy(
        {
          ...(options?.retry?.maximumAttempts === 1
            ? terminalActivityMocks
            : activityMocks),
          agentRunLimitSecondsActivity: agentRunLimitSecondsMock,
        } as Record<string, unknown>,
        {
          get(target, property) {
            activityProxyReads.push({ activity: String(property), options });
            return target[property as string];
          },
        },
      ),
  ),
  setHandler: vi.fn(),
  defineSignal: vi.fn((name: string) => ({ signal: name })),
  startChild: groupMocks.startChild,
  executeChild: groupMocks.executeChild,
  uuid4: () => "child-1",
  getExternalWorkflowHandle: vi.fn((id: string) => ({
    signal: (signal: unknown, ...args: unknown[]) =>
      groupMocks.externalSignal(id, signal, ...args),
  })),
  condition: vi.fn(async (predicate: () => boolean) => predicate()),
  workflowInfo: vi.fn(() => ({
    workflowId: "exec-123",
    taskQueue: "aegis-agents",
    ...historyModel,
  })),
  // Every other timer of a run is far shorter than the shortest run limit
  // these tests set, one hour.
  sleep: (ms: number | string) =>
    typeof ms === "number" && ms >= 3_600_000
      ? new Promise<void>((resolve) => {
          runLimit.waits.push(ms);
          runLimit.reach = resolve;
        })
      : sleepMock(ms),
  isCancellation: vi.fn(
    (error: unknown) => (error as Error)?.name === "CancelledFailure",
  ),
  CancellationScope: class {
    run<T>(fn: () => Promise<T>): Promise<T> {
      return fn();
    }
    cancel(): void {
      scopeCancels.push(true);
    }
    static current() {
      return {
        consideredCancelled:
          cancellationModel.rootCancelled &&
          cancellationModel.nonCancellableDepth === 0,
        get cancelRequested(): Promise<never> {
          return Promise.reject(
            Object.assign(new Error("cancelled"), { name: "CancelledFailure" }),
          );
        },
      };
    }
    static async nonCancellable<T>(fn: () => Promise<T>): Promise<T> {
      cancellationModel.nonCancellableDepth++;
      try {
        return await fn();
      } finally {
        cancellationModel.nonCancellableDepth--;
      }
    }
  },
  log: { info: vi.fn(), warn: vi.fn(), error: vi.fn(), debug: vi.fn() },
  patched: (mark: string) => {
    patchModel.asked?.(mark);
    return !patchModel.passedBefore.has(mark);
  },
}));

import {
  condition,
  log as workflowLog,
  proxyActivities,
  setHandler,
} from "@temporalio/workflow";
import { aegis_workflow } from "./aegis-workflow.js";

function baseDefinition(
  states: TemporalWorkflowDefinition["states"],
  initial = "BUILD",
): TemporalWorkflowDefinition {
  return {
    workflow_id: "wf-1",
    tenant_id: "local",
    name: "ci-workflow",
    version: "1.0.0",
    initial_state: initial,
    context: {},
    states,
  };
}

describe("aegis_workflow container orchestration behavior", () => {
  beforeEach(() => {
    for (const fn of Object.values(activityMocks)) {
      fn.mockReset();
    }
    for (const fn of Object.values(terminalActivityMocks)) {
      fn.mockReset();
    }
    executeAgentRpcMock.mockReset();
    activityMocks.publishEventActivity.mockResolvedValue(undefined);
  });

  // security-audits/019: a workflow runs no shell command in the
  // orchestrator. A definition registered before the kind was refused fails
  // the state, naming ContainerRun, and sends nothing to the orchestrator.
  it("fails a System state without running it", async () => {
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(
      baseDefinition(
        {
          RUN: {
            kind: "System",
            command: "env",
            transitions: [],
          },
        },
        "RUN",
      ),
    );

    const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

    expect(result.status).toBe("failed");
    expect(result.error).toContain("kind: ContainerRun");
  });

  // Temporal takes no payload over 2 MiB: neither what an activity is given or
  // answers, nor what the run does. A run whose steps print much ends as they
  // ended all the same.
  describe("steps that print much", () => {
    const LIMIT = 2_097_152;
    const bytes = (value: unknown) =>
      Buffer.byteLength(JSON.stringify(value) ?? "");
    /** The heaviest payload Temporal was sent, and every event. */
    let heaviest: number;
    let events: Array<Record<string, any>>;

    const taken = (value: unknown) => {
      heaviest = Math.max(heaviest, bytes(value));
      if (bytes(value) > LIMIT) {
        throw new Error("Complete result exceeds size limit.");
      }
    };
    const loud = (name: string, most: number) =>
      `${name} began\n${name[0].repeat(most)}\n${name} ended\n`;
    const printed = (name: string, stdout: number, stderr: number) => ({
      name,
      exit_code: 0,
      stdout: loud(`${name} out`, stdout),
      stderr: loud(`${name} err`, stderr),
      duration_ms: 1,
      attempts: 1,
    });
    const step = (name: string, transitions: unknown[] = [], more = {}) => ({
      kind: "ContainerRun",
      container_run_name: name,
      container_run_image: "alpine:3.20",
      container_run_command: ["true"],
      transitions,
      ...more,
    });
    const run = async (states: Record<string, any>, first: string) => {
      activityMocks.fetchWorkflowDefinition.mockResolvedValue(
        baseDefinition(states, first),
      );
      const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });
      taken(result);
      return result;
    };

    beforeEach(() => {
      heaviest = 0;
      events = [];
      activityMocks.publishEventActivity.mockImplementation(async (event) => {
        taken(event);
        events.push(event);
      });
    });

    it("a deploy that succeeds with 1 MiB of output ends its run completed", async () => {
      activityMocks.executeContainerRunActivity.mockResolvedValue(
        printed("deploy", 1_040_000, 8_000),
      );
      const result = await run({ DEPLOY: step("deploy") }, "DEPLOY");

      expect(result.error).toBeUndefined();
      expect(result.status).toBe("completed");
      const exited = events.find((e) => e.event_type === "WorkflowStateExited");
      expect(exited?.output.stdout).toMatch(/deploy out ended\n$/);
    });

    // A step's result goes with an event with its output in one place. The
    // run's last event has a `final_output` beside the blackboard, which
    // without an output_template is the last state's output (ITEM-42, DEC-15
    // clause 4): the run's own, as a template's rendering of it would be.
    it("an event carries a step's output once, and the run's last event its final_output beside", async () => {
      activityMocks.executeContainerRunActivity.mockResolvedValue(
        printed("test", 10, 10),
      );
      const result = await run({ TEST: step("test") }, "TEST");

      for (const event of events) {
        const steps = { ...event, final_output: undefined };
        const times = JSON.stringify(steps).split("test out ended").length - 1;
        expect(times).toBeLessThanOrEqual(1);
      }
      const ended = events.at(-1);
      expect(ended?.event_type).toBe("WorkflowExecutionCompleted");
      expect(ended?.final_blackboard.TEST.stdout).toMatch(/test out ended\n$/);
      expect(ended?.final_output.stdout).toBe(
        ended?.final_blackboard.TEST.stdout,
      );
      expect(ended?.final_output.stderr).toBe(
        ended?.final_blackboard.TEST.stderr,
      );
      // Templates of a parent run read either place.
      expect(result.output.stdout).toBe(result.output.output.stdout);
    });

    it("twelve loud steps, two of them parallel states, end the run completed", async () => {
      activityMocks.executeContainerRunActivity.mockImplementation(
        async ({ name }: { name: string }) => printed(name, 262_000, 262_000),
      );
      activityMocks.executeParallelContainerRunActivity.mockImplementation(
        async ({ steps }: { steps: Array<{ name: string }> }) => ({
          results: steps.map(({ name }) => printed(name, 150_000, 150_000)),
          completion: "all_succeed",
          overall_success: true,
          succeeded: steps.length,
          failed: 0,
        }),
      );
      const states: Record<string, any> = {};
      for (let i = 0; i < 12; i++) {
        const next =
          i < 11 ? [{ condition: "always", target: `S${i + 1}` }] : [];
        states[`S${i}`] =
          i % 6 === 5
            ? {
                kind: "ParallelContainerRun",
                parallel_container_steps: ["a", "b", "c"].map((name) => ({
                  name: `${name}${i}`,
                  image: "alpine:3.20",
                  command: ["true"],
                })),
                transitions: next,
              }
            : step(`s${i}`, next);
      }
      // The last step still reads all of the first one's output.
      states.S10.container_run_env = { FIRST: "{{S0.stdout}}" };
      const result = await run(states, "S0");

      expect(result.error).toBeUndefined();
      expect(result.status).toBe("completed");
      const last = activityMocks.executeContainerRunActivity.mock.calls.at(-1);
      expect(last?.[0].env.FIRST).toBe(printed("s0", 262_000, 0).stdout);
      const ended = events.at(-1);
      expect(ended?.event_type).toBe("WorkflowExecutionCompleted");
      for (let i = 0; i < 12; i++) {
        const state = ended?.final_blackboard[`S${i}`];
        const stdout = (i % 6 === 5 ? state.results[2] : state).stdout;
        expect(stdout).toMatch(/ out ended\n$/);
        expect(stdout).toContain("bytes left out here");
      }
    });

    it("an agent after loud steps is given a context that Temporal takes", async () => {
      activityMocks.executeContainerRunActivity.mockImplementation(
        async ({ name }: { name: string }) => printed(name, 262_000, 262_000),
      );
      activityMocks.executeAgentActivity.mockImplementation(async (params) => {
        taken(params);
        return { status: "completed", output: "Read.", execution_id: "e-1" };
      });
      const result = await run(
        {
          A: step("a", [{ condition: "always", target: "B" }]),
          B: step("b", [{ condition: "always", target: "C" }]),
          C: step("c", [{ condition: "always", target: "READ" }]),
          READ: { kind: "Agent", agent: "reader", input: "x", transitions: [] },
        },
        "A",
      );
      expect(result.error).toBeUndefined();
      const [{ context }] =
        activityMocks.executeAgentActivity.mock.calls.at(-1) ?? [];
      expect(context.A.stdout).toMatch(/a out ended\n$/);
      expect(context.A.output.stdout).toBe(context.A.stdout);
    });

    it("a failed step's reason is cut between two characters", async () => {
      activityMocks.executeContainerRunActivity.mockResolvedValue({
        ...printed("test", 1, 1),
        exit_code: 1,
        stdout: "",
        stderr: `${"😀".repeat(300)}!`,
      });
      const result = await run({ TEST: step("test") }, "TEST");
      expect(result.status).toBe("failed");
      expect(result.error).toMatch(/😀!$/);
      expect((result.error as any).isWellFormed()).toBe(true);
    });
  });

  // AEGIS ADR-169, Update of 2026-12-19 (where a service is declared).
  describe("a step's cache and artifacts", () => {
    const ok = {
      exit_code: 0,
      stdout: "",
      stderr: "",
      duration_ms: 1,
      attempts: 1,
      cache_restored_key: "npm-abc",
      cache_saved: false,
      artifacts_kept: true,
    };

    it("sends a ContainerRun state's cache with its keys rendered, and its artifacts", async () => {
      activityMocks.fetchWorkflowDefinition.mockResolvedValue(
        baseDefinition(
          {
            TEST: {
              kind: "ContainerRun",
              container_run_name: "test",
              container_run_image: "node:24",
              container_run_command: ["npm", "test"],
              cache: {
                key: "npm-{{input.lock}}",
                restore_keys: ["npm-"],
                paths: ["/root/.npm"],
              },
              artifacts: {
                name: "report",
                paths: ["/out/report"],
                expire_in: "7d",
              },
              transitions: [],
            },
          },
          "TEST",
        ),
      );
      activityMocks.executeContainerRunActivity.mockResolvedValue(ok);

      const result = await aegis_workflow({
        workflow_id: "wf-1",
        input: { lock: "abc" },
      });

      expect(result.status).toBe("completed");
      const sent = activityMocks.executeContainerRunActivity.mock.calls[0][0];
      expect(sent.cache).toEqual({
        key: "npm-abc",
        restore_keys: ["npm-"],
        paths: ["/root/.npm"],
      });
      expect(sent.artifacts).toEqual({
        name: "report",
        paths: ["/out/report"],
        expire_in: "7d",
      });
    });

    // AEGIS ADR-050 E11: the worker holds no files, so a key names them for
    // the orchestrator, which holds the run's tree and hashes them there.
    it("names the files a key is hashed by, for the orchestrator to hash", async () => {
      activityMocks.fetchWorkflowDefinition.mockResolvedValue(
        baseDefinition(
          {
            TEST: {
              kind: "ContainerRun",
              container_run_name: "test",
              container_run_image: "node:24",
              container_run_command: ["npm", "test"],
              cache: {
                key: 'npm-{{hash_files "apps/web/package-lock.json"}}',
                restore_keys: ['{{input.os}}-{{hash_files "a b" "c)@d"}}', "npm-"],
                paths: ["/root/.npm"],
              },
              transitions: [],
            },
          },
          "TEST",
        ),
      );
      activityMocks.executeContainerRunActivity.mockResolvedValue(ok);

      await aegis_workflow({ workflow_id: "wf-1", input: { os: "alpine" } });

      const sent = activityMocks.executeContainerRunActivity.mock.calls[0][0];
      expect(sent.cache.key).toBe(
        "npm-@files(f=apps%2Fweb%2Fpackage-lock.json)@",
      );
      expect(sent.cache.restore_keys).toEqual([
        "alpine-@files(f=a%20b&f=c)%40d)@",
        "npm-",
      ]);
    });

    it("reports what became of the cache in the state's result", async () => {
      activityMocks.fetchWorkflowDefinition.mockResolvedValue(
        baseDefinition(
          {
            TEST: {
              kind: "ContainerRun",
              container_run_name: "test",
              container_run_image: "node:24",
              container_run_command: ["npm", "test"],
              cache: { key: "npm-abc", paths: ["/root/.npm"] },
              transitions: [],
            },
          },
          "TEST",
        ),
      );
      activityMocks.executeContainerRunActivity.mockResolvedValue(ok);

      const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

      expect(result.status).toBe("completed");
      expect(result.blackboard?.TEST?.output?.cache).toEqual({
        restored_key: "npm-abc",
        saved: false,
      });
    });

    it("sends each parallel step's cache with its keys rendered", async () => {
      activityMocks.fetchWorkflowDefinition.mockResolvedValue(
        baseDefinition(
          {
            TEST: {
              kind: "ParallelContainerRun",
              parallel_container_steps: [
                {
                  name: "lint",
                  image: "node:24",
                  command: ["npm", "run", "lint"],
                  cache: {
                    key: "npm-{{input.lock}}",
                    restore_keys: ["npm-"],
                    paths: ["/root/.npm"],
                  },
                },
              ],
              transitions: [],
            },
          },
          "TEST",
        ),
      );
      activityMocks.executeParallelContainerRunActivity.mockResolvedValue({
        results: [{ name: "lint", ...ok }],
        all_succeeded: true,
        any_succeeded: true,
      });

      await aegis_workflow({ workflow_id: "wf-1", input: { lock: "abc" } });

      const sent =
        activityMocks.executeParallelContainerRunActivity.mock.calls[0][0];
      expect(sent.steps[0].cache).toEqual({
        key: "npm-abc",
        restore_keys: ["npm-"],
        paths: ["/root/.npm"],
      });
    });
  });

  // zaru ITEM-1467 (option (a), security coordinator W86 under the re-triage
  // rule): container command elements and env values travel as an argv array
  // and an env map, never through HTML. HTML-escaping corrupted them
  // (`&` became `&amp;`) and protected nothing. Env values and argv-mode
  // command elements render raw; shell-mode command elements (ADR-050
  // `sh -c`) keep today's handling.
  describe("container command and env rendering", () => {
    const raw = 'a&b <c> "d"';
    const ok = {
      exit_code: 0,
      stdout: "",
      stderr: "",
      duration_ms: 1,
      attempts: 1,
    };

    it("sends a ContainerRun argument and env value unchanged in argv mode", async () => {
      activityMocks.fetchWorkflowDefinition.mockResolvedValue(
        baseDefinition(
          {
            RUN: {
              kind: "ContainerRun",
              container_run_image: "alpine:3",
              container_run_command: ["echo", "{{input.q}}"],
              container_run_env: { Q: "{{input.q}}" },
              transitions: [],
            },
          },
          "RUN",
        ),
      );
      activityMocks.executeContainerRunActivity.mockResolvedValue(ok);

      await aegis_workflow({ workflow_id: "wf-1", input: { q: raw } });

      const sent = activityMocks.executeContainerRunActivity.mock.calls[0][0];
      expect(sent.command).toEqual(["echo", raw]);
      expect(sent.env.Q).toBe(raw);
    });

    it("keeps a shell-mode ContainerRun argument as today, and its env value raw", async () => {
      activityMocks.fetchWorkflowDefinition.mockResolvedValue(
        baseDefinition(
          {
            RUN: {
              kind: "ContainerRun",
              container_run_image: "alpine:3",
              container_run_command: ["echo", "{{input.q}}"],
              container_run_env: { Q: "{{input.q}}" },
              container_run_shell: true,
              transitions: [],
            },
          },
          "RUN",
        ),
      );
      activityMocks.executeContainerRunActivity.mockResolvedValue(ok);

      await aegis_workflow({ workflow_id: "wf-1", input: { q: raw } });

      const sent = activityMocks.executeContainerRunActivity.mock.calls[0][0];
      expect(sent.command).toEqual(["echo", "a&amp;b &lt;c&gt; &quot;d&quot;"]);
      expect(sent.env.Q).toBe(raw);
    });

    it("sends a parallel step's argument and env value unchanged in argv mode, and keeps shell mode as today", async () => {
      activityMocks.fetchWorkflowDefinition.mockResolvedValue(
        baseDefinition(
          {
            RUN: {
              kind: "ParallelContainerRun",
              parallel_container_steps: [
                {
                  name: "argv",
                  image: "alpine:3",
                  command: ["echo", "{{input.q}}"],
                  env: { Q: "{{input.q}}" },
                },
                {
                  name: "shell",
                  image: "alpine:3",
                  command: ["echo", "{{input.q}}"],
                  env: { Q: "{{input.q}}" },
                  shell: true,
                },
              ],
              transitions: [],
            },
          },
          "RUN",
        ),
      );
      activityMocks.executeParallelContainerRunActivity.mockResolvedValue({
        results: [
          { name: "argv", ...ok },
          { name: "shell", ...ok },
        ],
        all_succeeded: true,
        any_succeeded: true,
      });

      await aegis_workflow({ workflow_id: "wf-1", input: { q: raw } });

      const sent =
        activityMocks.executeParallelContainerRunActivity.mock.calls[0][0];
      expect(sent.steps[0].command).toEqual(["echo", raw]);
      expect(sent.steps[0].env).toEqual({ Q: raw });
      expect(sent.steps[1].command).toEqual([
        "echo",
        "a&amp;b &lt;c&gt; &quot;d&quot;",
      ]);
      expect(sent.steps[1].env).toEqual({ Q: raw });
    });
  });

  describe("a container state's services", () => {
    const withPostgres = () =>
      baseDefinition(
        {
          TEST: {
            kind: "ContainerRun",
            container_run_name: "test",
            container_run_image: "node:24",
            container_run_command: ["npm", "test"],
            services: [
              {
                name: "postgres",
                image: "pgvector/pgvector:pg18",
                env: { POSTGRES_PASSWORD: "{{input.password}}" },
                ports: [5432],
              },
            ],
            transitions: [],
          },
        },
        "TEST",
      );

    it("starts them before the step, rendered, and stops them after", async () => {
      activityMocks.fetchWorkflowDefinition.mockResolvedValue(withPostgres());
      const order: string[] = [];
      activityMocks.startStateServicesActivity.mockImplementation(async () => {
        order.push("start");
        return { services: [{ name: "postgres", address: "10.1.0.2" }] };
      });
      activityMocks.executeContainerRunActivity.mockImplementation(async () => {
        order.push("step");
        return {
          exit_code: 0,
          stdout: "",
          stderr: "",
          duration_ms: 1,
          attempts: 1,
        };
      });
      activityMocks.stopStateServicesActivity.mockImplementation(async () => {
        order.push("stop");
        return { removed: 1 };
      });

      const result = await aegis_workflow({
        workflow_id: "wf-1",
        input: { password: "s3cret" },
      });

      expect(result.status).toBe("completed");
      expect(order).toEqual(["start", "step", "stop"]);
      const started = activityMocks.startStateServicesActivity.mock.calls[0][0];
      expect(started.state_name).toBe("TEST");
      expect(started.services).toEqual([
        {
          name: "postgres",
          image: "pgvector/pgvector:pg18",
          env: { POSTGRES_PASSWORD: "s3cret" },
          command: [],
          ports: [5432],
          registry_credentials: "",
        },
      ]);
      expect(
        activityMocks.stopStateServicesActivity.mock.calls[0][0],
      ).toMatchObject({
        state_name: "TEST",
      });
    });

    it("renders a service's image against the blackboard, as its env is", async () => {
      const image = `sha256:${"e".repeat(64)}`;
      activityMocks.fetchWorkflowDefinition.mockResolvedValue(
        baseDefinition(
          {
            TEST: {
              kind: "ContainerRun",
              container_run_name: "test",
              container_run_image: "node:24",
              container_run_command: ["npm", "test"],
              services: [
                {
                  name: "pgbouncer",
                  image: "{{{input.pgbouncer}}}",
                  ports: [6432],
                },
              ],
              transitions: [],
            },
          },
          "TEST",
        ),
      );
      activityMocks.startStateServicesActivity.mockResolvedValue({
        services: [],
      });
      activityMocks.executeContainerRunActivity.mockResolvedValue({
        exit_code: 0,
        stdout: "",
        stderr: "",
        duration_ms: 1,
        attempts: 1,
      });
      activityMocks.stopStateServicesActivity.mockResolvedValue({ removed: 1 });

      await aegis_workflow({
        workflow_id: "wf-1",
        input: { pgbouncer: image },
      });

      expect(
        activityMocks.startStateServicesActivity.mock.calls[0][0].services[0]
          .image,
      ).toBe(image);
    });

    it("stops them when the step fails", async () => {
      activityMocks.fetchWorkflowDefinition.mockResolvedValue(withPostgres());
      activityMocks.startStateServicesActivity.mockResolvedValue({
        services: [],
      });
      activityMocks.executeContainerRunActivity.mockRejectedValue(
        new Error("the engine is gone"),
      );
      activityMocks.stopStateServicesActivity.mockResolvedValue({ removed: 1 });

      const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

      expect(result.status).toBe("failed");
      expect(activityMocks.stopStateServicesActivity).toHaveBeenCalledTimes(1);
    });

    it("fails the state with the service's reason and runs no step when one does not start", async () => {
      activityMocks.fetchWorkflowDefinition.mockResolvedValue(withPostgres());
      const cause = new Error(
        "service postgres of state TEST did not start: exited with code 1",
      );
      activityMocks.startStateServicesActivity.mockRejectedValue(
        Object.assign(new Error("Activity task failed"), { cause }),
      );
      activityMocks.stopStateServicesActivity.mockResolvedValue({ removed: 0 });

      const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

      expect(result.status).toBe("failed");
      expect(result.error).toBe(
        "service postgres of state TEST did not start: exited with code 1",
      );
      expect(activityMocks.executeContainerRunActivity).not.toHaveBeenCalled();
      expect(activityMocks.stopStateServicesActivity).toHaveBeenCalledTimes(1);
    });

    it("asks for nothing when a state declares none", async () => {
      activityMocks.fetchWorkflowDefinition.mockResolvedValue(
        baseDefinition({
          BUILD: {
            kind: "ContainerRun",
            container_run_name: "build",
            container_run_image: "rust:1.75",
            container_run_command: ["cargo", "build"],
            transitions: [],
          },
        }),
      );
      activityMocks.executeContainerRunActivity.mockResolvedValue({
        exit_code: 0,
        stdout: "",
        stderr: "",
        duration_ms: 1,
        attempts: 1,
      });

      await aegis_workflow({ workflow_id: "wf-1", input: {} });

      expect(activityMocks.startStateServicesActivity).not.toHaveBeenCalled();
      expect(activityMocks.stopStateServicesActivity).not.toHaveBeenCalled();
    });
  });

  it("stores ContainerRun output shape with nested output object for blackboard templates", async () => {
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(
      baseDefinition({
        BUILD: {
          kind: "ContainerRun",
          container_run_name: "build",
          container_run_image: "rust:1.75",
          container_run_command: ["cargo", "build"],
          transitions: [],
        },
      }),
    );
    activityMocks.executeContainerRunActivity.mockResolvedValue({
      exit_code: 0,
      stdout: "build-ok",
      stderr: "",
      duration_ms: 120,
      attempts: 1,
    });

    const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });
    const build = result.blackboard?.BUILD;

    expect(result.status).toBe("completed");
    expect(activityMocks.fetchWorkflowDefinition).toHaveBeenCalledWith(
      "wf-1",
      "",
    );
    expect(build?.status).toBe("success");
    expect(build?.output?.exit_code).toBe(0);
    expect(build?.output?.stdout).toBe("build-ok");
    expect(build?.exit_code).toBe(0);
  });

  // AEGIS ITEM-93: a run, a Subworkflow's child run included (it is started
  // with the parent's tenant), loads its definition within its own tenant.
  it("fetches the definition within the run's tenant", async () => {
    activityMocks.fetchWorkflowDefinition.mockResolvedValue({
      ...baseDefinition({
        BUILD: {
          kind: "ContainerRun",
          container_run_name: "build",
          container_run_image: "rust:1.75",
          container_run_command: ["cargo", "build"],
          transitions: [],
        },
      }),
      tenant_id: "tenant-a",
    });
    activityMocks.executeContainerRunActivity.mockResolvedValue({
      exit_code: 0,
      stdout: "",
      stderr: "",
      duration_ms: 1,
      attempts: 1,
    });

    await aegis_workflow({
      workflow_id: "wf-1",
      input: {},
      tenant_id: "tenant-a",
    });

    expect(activityMocks.fetchWorkflowDefinition).toHaveBeenCalledWith(
      "wf-1",
      "tenant-a",
    );
  });

  it("routes on_success using container exit code 0", async () => {
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(
      baseDefinition(
        {
          BUILD: {
            kind: "ContainerRun",
            container_run_name: "build",
            container_run_image: "rust:1.75",
            container_run_command: ["cargo", "build"],
            transitions: [
              { condition: "on_success", target: "PASS" },
              { condition: "on_failure", target: "FAIL" },
            ],
          },
          PASS: {
            kind: "Action",
            action: "update_blackboard",
            args: { note: "echo pass" },
            transitions: [],
          },
          FAIL: {
            kind: "Action",
            action: "update_blackboard",
            args: { note: "echo fail" },
            transitions: [],
          },
        },
        "BUILD",
      ),
    );
    activityMocks.executeContainerRunActivity.mockResolvedValue({
      exit_code: 0,
      stdout: "ok",
      stderr: "",
      duration_ms: 10,
      attempts: 1,
    });

    const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });
    expect(result.final_state).toBe("PASS");
  });

  it("routes on_failure using non-zero container exit code", async () => {
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(
      baseDefinition(
        {
          BUILD: {
            kind: "ContainerRun",
            container_run_name: "build",
            container_run_image: "rust:1.75",
            container_run_command: ["cargo", "build"],
            transitions: [
              { condition: "on_success", target: "PASS" },
              { condition: "on_failure", target: "FAIL" },
            ],
          },
          PASS: {
            kind: "Action",
            action: "update_blackboard",
            args: { note: "echo pass" },
            transitions: [],
          },
          FAIL: {
            kind: "Action",
            action: "update_blackboard",
            args: { note: "echo fail" },
            transitions: [],
          },
        },
        "BUILD",
      ),
    );
    activityMocks.executeContainerRunActivity.mockResolvedValue({
      exit_code: 2,
      stdout: "",
      stderr: "compile failed",
      duration_ms: 10,
      attempts: 1,
    });

    const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });
    expect(result.final_state).toBe("FAIL");
  });

  it("ends the run failed when it ends in a terminal state that says outcome: failed", async () => {
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(
      baseDefinition(
        {
          BUILD: {
            kind: "ContainerRun",
            container_run_name: "build",
            container_run_image: "node:24",
            container_run_command: ["npm", "test"],
            transitions: [
              { condition: "exit_code_zero", target: "PASSED" },
              { condition: "exit_code_non_zero", target: "FAILED" },
            ],
          },
          PASSED: {
            kind: "Action",
            action: "update_blackboard",
            args: { note: "passed" },
            transitions: [],
          },
          FAILED: {
            kind: "Action",
            action: "update_blackboard",
            args: { note: "failed" },
            outcome: "failed",
            transitions: [],
          },
        },
        "BUILD",
      ),
    );
    activityMocks.executeContainerRunActivity.mockResolvedValue({
      exit_code: 1,
      stdout: "FAIL src/a.test.ts",
      stderr: "3 tests failed",
      duration_ms: 10,
      attempts: 1,
    });

    const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

    expect(result.status).toBe("failed");
    expect(result.final_state).toBe("FAILED");
    expect(result.error).toBe(
      "the run ended in state 'FAILED', which says outcome: failed; state 'BUILD' before it exited 1: 3 tests failed; its output ended: FAIL src/a.test.ts",
    );
    expect(activityMocks.publishEventActivity).toHaveBeenCalledWith(
      expect.objectContaining({ event_type: "WorkflowExecutionFailed" }),
    );
    expect(activityMocks.publishEventActivity).not.toHaveBeenCalledWith(
      expect.objectContaining({ event_type: "WorkflowExecutionCompleted" }),
    );
    expect(activityMocks.destroyWorkspaceVolumeActivity.mock.calls.length).toBe(
      activityMocks.createEphemeralWorkspaceActivity.mock.calls.length,
    );
  });

  it("names only the failed state when the run starts in a terminal state that says outcome: failed", async () => {
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(
      baseDefinition(
        {
          REFUSE: {
            kind: "Action",
            action: "update_blackboard",
            args: { note: "refused" },
            outcome: "failed",
            transitions: [],
          },
        },
        "REFUSE",
      ),
    );

    const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

    expect(result.status).toBe("failed");
    expect(result.final_state).toBe("REFUSE");
    expect(result.error).toBe(
      "the run ended in state 'REFUSE', which says outcome: failed",
    );
  });

  it("still ends the run completed in a terminal state with no outcome", async () => {
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(
      baseDefinition(
        {
          BUILD: {
            kind: "ContainerRun",
            container_run_name: "build",
            container_run_image: "node:24",
            container_run_command: ["npm", "test"],
            transitions: [
              { condition: "exit_code_zero", target: "PASSED" },
              { condition: "exit_code_non_zero", target: "FAILED" },
            ],
          },
          PASSED: {
            kind: "Action",
            action: "update_blackboard",
            args: { note: "passed" },
            transitions: [],
          },
          FAILED: {
            kind: "Action",
            action: "update_blackboard",
            args: { note: "failed" },
            outcome: "failed",
            transitions: [],
          },
        },
        "BUILD",
      ),
    );
    activityMocks.executeContainerRunActivity.mockResolvedValue({
      exit_code: 0,
      stdout: "ok",
      stderr: "",
      duration_ms: 10,
      attempts: 1,
    });

    const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

    expect(result.status).toBe("completed");
    expect(result.final_state).toBe("PASSED");
  });

  it("supports exit_code_non_zero transition for ContainerRun outputs", async () => {
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(
      baseDefinition(
        {
          BUILD: {
            kind: "ContainerRun",
            container_run_name: "build",
            container_run_image: "rust:1.75",
            container_run_command: ["cargo", "build"],
            transitions: [
              { condition: "exit_code_non_zero", target: "FAIL" },
              { condition: "always", target: "PASS" },
            ],
          },
          PASS: {
            kind: "Action",
            action: "update_blackboard",
            args: { note: "echo pass" },
            transitions: [],
          },
          FAIL: {
            kind: "Action",
            action: "update_blackboard",
            args: { note: "echo fail" },
            transitions: [],
          },
        },
        "BUILD",
      ),
    );
    activityMocks.executeContainerRunActivity.mockResolvedValue({
      exit_code: 9,
      stdout: "",
      stderr: "failed",
      duration_ms: 10,
      attempts: 1,
    });

    const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });
    expect(result.final_state).toBe("FAIL");
  });

  it("returns ParallelContainerRun blackboard output keyed by step name", async () => {
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(
      baseDefinition(
        {
          TEST: {
            kind: "ParallelContainerRun",
            parallel_container_steps: [
              {
                name: "unit-tests",
                image: "rust:1.75",
                command: ["cargo", "test"],
              },
              {
                name: "lint",
                image: "rust:1.75",
                command: ["cargo", "clippy"],
              },
            ],
            parallel_container_completion: "all_succeed",
            transitions: [],
          },
        },
        "TEST",
      ),
    );
    activityMocks.executeParallelContainerRunActivity.mockResolvedValue({
      overall_success: true,
      completion: "all_succeed",
      succeeded: 2,
      failed: 0,
      results: [
        {
          name: "unit-tests",
          exit_code: 0,
          stdout: "ok",
          stderr: "",
          duration_ms: 12,
        },
        {
          name: "lint",
          exit_code: 0,
          stdout: "ok",
          stderr: "",
          duration_ms: 8,
        },
      ],
    });

    const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });
    const testOutput = result.blackboard?.TEST?.output;

    expect(result.status).toBe("completed");
    expect(testOutput?.["unit-tests"]?.stdout).toBe("ok");
    expect(testOutput?.["lint"]?.exit_code).toBe(0);
  });

  // AEGIS ADR-170: every event names the run's tenant, and a parallel state
  // reports each step, not an aggregate: each start, then each step's result.
  it("publishes each ParallelContainerRun step's start and result, every event with the run's tenant", async () => {
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(
      baseDefinition(
        {
          TEST: {
            kind: "ParallelContainerRun",
            parallel_container_steps: [
              { name: "unit", image: "rust:1.75", command: ["cargo", "test"] },
              {
                name: "lint",
                image: "rust:1.76",
                command: ["cargo", "clippy"],
              },
            ],
            parallel_container_completion: "all_succeed",
            transitions: [],
          },
        },
        "TEST",
      ),
    );
    activityMocks.executeParallelContainerRunActivity.mockResolvedValue({
      overall_success: false,
      completion: "all_succeed",
      succeeded: 1,
      failed: 1,
      results: [
        {
          name: "unit",
          exit_code: 0,
          stdout: "ok",
          stderr: "",
          duration_ms: 12,
        },
        {
          name: "lint",
          exit_code: 1,
          stdout: "",
          stderr: "2 warnings",
          duration_ms: 8,
        },
      ],
    });

    await aegis_workflow({
      workflow_id: "wf-1",
      input: {},
      tenant_id: "tenant-acme",
    });

    const events = activityMocks.publishEventActivity.mock.calls.map(
      ([event]: [Record<string, unknown>]) => event,
    );
    expect(events.length).toBeGreaterThan(0);
    for (const event of events) {
      expect(event.tenant_id).toBe("tenant-acme");
    }
    const steps = events
      .filter((event) => String(event.event_type).startsWith("ContainerRun"))
      .map(({ event_type, state_name, name, image, exit_code, stderr }) => ({
        event_type,
        state_name,
        name,
        ...(image ? { image } : {}),
        ...(exit_code !== undefined ? { exit_code } : {}),
        ...(stderr ? { stderr } : {}),
      }));
    expect(steps).toEqual([
      {
        event_type: "ContainerRunStarted",
        state_name: "TEST",
        name: "unit",
        image: "rust:1.75",
      },
      {
        event_type: "ContainerRunStarted",
        state_name: "TEST",
        name: "lint",
        image: "rust:1.76",
      },
      {
        event_type: "ContainerRunCompleted",
        state_name: "TEST",
        name: "unit",
        exit_code: 0,
      },
      {
        event_type: "ContainerRunFailed",
        state_name: "TEST",
        name: "lint",
        exit_code: 1,
        stderr: "2 warnings",
      },
    ]);
  });

  it("passes -s flag when runner_flags is '-s' so Python does not prepend /workspace to sys.path", async () => {
    // Regression: without runner_flags="-s", `python /workspace/solution.py` puts
    // /workspace at sys.path[0].  Every import then triggers _fill_cache which
    // calls readdir on the FUSE mount — a directory-enumeration operation the FUSE
    // implementation does not support — yielding OSError: [Errno 5] Input/output
    // error before a single line of user code executes.
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(
      baseDefinition(
        {
          EXECUTE_CODE: {
            kind: "ContainerRun",
            container_run_name: "execute-user-code",
            container_run_image: "python:3.12-slim",
            container_run_command: [
              "{{input.runner}}",
              "{{input.runner_flags}}",
              "/workspace/solution.{{input.language_ext}}",
            ],
            transitions: [],
          },
        },
        "EXECUTE_CODE",
      ),
    );
    activityMocks.executeContainerRunActivity.mockResolvedValue({
      exit_code: 0,
      stdout: "42",
      stderr: "",
      duration_ms: 80,
      attempts: 1,
    });

    await aegis_workflow({
      workflow_id: "wf-1",
      input: {
        runner: "python3",
        runner_flags: "-s",
        language_ext: "py",
      },
    });

    const call = activityMocks.executeContainerRunActivity.mock.calls[0][0];
    expect(call.command).toEqual(["python3", "-s", "/workspace/solution.py"]);
  });

  it("omits runner_flags from command when runner_flags is empty string", async () => {
    // Regression: when runner_flags resolves to "" (e.g. for node or bash), the
    // empty string must not be forwarded as an argument — it would be treated as
    // an invalid filename by the interpreter.
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(
      baseDefinition(
        {
          EXECUTE_CODE: {
            kind: "ContainerRun",
            container_run_name: "execute-user-code",
            container_run_image: "node:22-slim",
            container_run_command: [
              "{{input.runner}}",
              "{{input.runner_flags}}",
              "/workspace/solution.{{input.language_ext}}",
            ],
            transitions: [],
          },
        },
        "EXECUTE_CODE",
      ),
    );
    activityMocks.executeContainerRunActivity.mockResolvedValue({
      exit_code: 0,
      stdout: "hello",
      stderr: "",
      duration_ms: 40,
      attempts: 1,
    });

    await aegis_workflow({
      workflow_id: "wf-1",
      input: {
        runner: "node",
        runner_flags: "",
        language_ext: "js",
      },
    });

    const call = activityMocks.executeContainerRunActivity.mock.calls[0][0];
    expect(call.command).toEqual(["node", "/workspace/solution.js"]);
  });

  it("sends the state's run_as_user and read-only root with the step (AEGIS ADR-087 D5, ITEM-7)", async () => {
    // Regression: the EXECUTE_CODE state declares run_as_user "65534:65534"
    // and read_only_root_filesystem true, and the worker dropped both, so
    // generated code ran as the image's user (root) on a writable root.
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(
      baseDefinition(
        {
          EXECUTE_CODE: {
            kind: "ContainerRun",
            container_run_name: "execute-user-code",
            container_run_image: "python:3.12-slim",
            container_run_command: ["python3", "/workspace/solution.py"],
            container_run_run_as_user: "65534:65534",
            container_run_read_only_root_filesystem: true,
            transitions: [],
          },
        },
        "EXECUTE_CODE",
      ),
    );
    activityMocks.executeContainerRunActivity.mockResolvedValue({
      exit_code: 0,
      stdout: "42",
      stderr: "",
      duration_ms: 80,
      attempts: 1,
    });

    await aegis_workflow({ workflow_id: "wf-1", input: {} });

    const call = activityMocks.executeContainerRunActivity.mock.calls[0][0];
    expect(call.run_as_user).toBe("65534:65534");
    expect(call.read_only_root_filesystem).toBe(true);
  });

  it("sends a writable root and no user for a step that declares neither (AEGIS ADR-087 D5)", async () => {
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(
      baseDefinition(
        {
          BUILD: {
            kind: "ContainerRun",
            container_run_name: "build",
            container_run_image: "rust:1-slim",
            container_run_command: ["cargo", "build"],
            transitions: [],
          },
        },
        "BUILD",
      ),
    );
    activityMocks.executeContainerRunActivity.mockResolvedValue({
      exit_code: 0,
      stdout: "",
      stderr: "",
      duration_ms: 10,
      attempts: 1,
    });

    await aegis_workflow({ workflow_id: "wf-1", input: {} });

    const call = activityMocks.executeContainerRunActivity.mock.calls[0][0];
    expect(call.run_as_user).toBeUndefined();
    expect(call.read_only_root_filesystem).toBe(false);
  });

  it("sends each ParallelContainerRun step's run_as_user and read-only root (AEGIS ADR-087 D5, ITEM-7)", async () => {
    // Regression: the single ContainerRun path sends both, and the parallel
    // path dropped them when it rendered its steps.
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(
      baseDefinition(
        {
          CHECKS: {
            kind: "ParallelContainerRun",
            parallel_container_steps: [
              {
                name: "sealed",
                image: "python:3.11-slim",
                command: ["python3", "/workspace/solution.py"],
                run_as_user: "65534:65534",
                read_only_root_filesystem: true,
              },
              { name: "plain", image: "alpine", command: ["true"] },
            ],
            parallel_container_completion: "all_succeed",
            transitions: [],
          },
        },
        "CHECKS",
      ),
    );
    activityMocks.executeParallelContainerRunActivity.mockResolvedValue({
      overall_success: true,
      completion: "all_succeed",
      succeeded: 2,
      failed: 0,
      results: [
        {
          name: "sealed",
          exit_code: 0,
          stdout: "",
          stderr: "",
          duration_ms: 1,
        },
        { name: "plain", exit_code: 0, stdout: "", stderr: "", duration_ms: 1 },
      ],
    });

    await aegis_workflow({ workflow_id: "wf-1", input: {} });

    const steps =
      activityMocks.executeParallelContainerRunActivity.mock.calls[0][0].steps;
    expect(steps[0].run_as_user).toBe("65534:65534");
    expect(steps[0].read_only_root_filesystem).toBe(true);
    expect(steps[1].run_as_user).toBeUndefined();
    expect(steps[1].read_only_root_filesystem).toBeUndefined();
  });

  it("merges startup blackboard overrides at top level and preserves workflow metadata", async () => {
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(
      baseDefinition(
        {
          BUILD: {
            kind: "Agent",
            agent: "builder-agent",
            input:
              "Repo {{repo}} for {{owner}} on {{workflow.name}} {{input.branch}}",
            transitions: [],
          },
        },
        "BUILD",
      ),
    );
    activityMocks.executeAgentActivity.mockResolvedValue({
      status: "completed",
      output: "done",
      iterations: 1,
    });

    const result = await aegis_workflow({
      workflow_id: "wf-1",
      input: { branch: "main" },
      blackboard: { owner: "alice", repo: "override-repo" },
    });

    expect(result.status).toBe("completed");
    expect(activityMocks.executeAgentActivity).toHaveBeenCalledWith(
      expect.objectContaining({
        input: "Repo override-repo for alice on ci-workflow main",
        context: expect.objectContaining({
          owner: "alice",
          repo: "override-repo",
          input: expect.objectContaining({
            branch: "main",
          }),
          workflow: expect.objectContaining({
            name: "ci-workflow",
          }),
        }),
      }),
    );
  });

  it("transitions past PLAN when the runtime child execution completes with JSON output", async () => {
    const actualActivities = await vi.importActual<
      typeof import("../activities/index.js")
    >("../activities/index.js");

    activityMocks.fetchWorkflowDefinition.mockResolvedValue(
      baseDefinition(
        {
          PLAN: {
            kind: "Agent",
            agent: "123e4567-e89b-12d3-a456-426614174000",
            input: "plan",
            transitions: [{ condition: "on_success", target: "NEXT" }],
          },
          NEXT: {
            kind: "Action",
            action: "update_blackboard",
            args: { note: "echo {{PLAN.output.workflow_prompt}}" },
            transitions: [],
          },
        },
        "PLAN",
      ),
    );
    activityMocks.executeAgentActivity.mockImplementation(
      actualActivities.executeAgentActivity,
    );
    executeAgentRpcMock.mockResolvedValue([
      {
        event_type: "ExecutionCompleted",
        execution_id: "child-exec-1",
        timestamp: "2026-03-22T08:32:12.572760Z",
        final_output: JSON.stringify({
          workflow_prompt: "generate-workflow",
        }),
        total_iterations: 1,
      },
    ]);

    const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

    expect(executeAgentRpcMock).toHaveBeenCalledWith(
      expect.objectContaining({
        agent_id: "123e4567-e89b-12d3-a456-426614174000",
        workflow_execution_id: "exec-123",
      }),
      expect.anything(),
    );
    const request = executeAgentRpcMock.mock.calls[0][0];
    expect(request.parent_execution_id).toBeUndefined();
    expect(result.status).toBe("completed");
    expect(result.final_state).toBe("NEXT");
    expect(result.blackboard?.PLAN?.output?.workflow_prompt).toBe(
      "generate-workflow",
    );
    expect(result.blackboard?.note).toBe("echo generate-workflow");
  });

  it("routes the final workflow-creator-validator-agent through the terminal activity proxy and fails cleanly on error", async () => {
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(
      baseDefinition(
        {
          GENERATE_AND_REGISTER_WORKFLOW: {
            kind: "Agent",
            agent: "workflow-creator-validator-agent",
            input: "validate and register",
            transitions: [],
          },
        },
        "GENERATE_AND_REGISTER_WORKFLOW",
      ),
    );
    terminalActivityMocks.executeAgentActivity.mockRejectedValue(
      new Error("Connection dropped"),
    );

    const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

    expect(terminalActivityMocks.executeAgentActivity).toHaveBeenCalledWith(
      expect.objectContaining({
        agentId: "workflow-creator-validator-agent",
      }),
    );
    expect(activityMocks.executeAgentActivity).not.toHaveBeenCalled();
    expect(result.status).toBe("failed");
    expect(result.error).toContain("Connection dropped");
    expect(activityMocks.publishEventActivity).toHaveBeenCalledWith(
      expect.objectContaining({
        event_type: "WorkflowExecutionFailed",
      }),
    );
  });

  it("names an activity failure's cause in WorkflowIterationFailed", async () => {
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(
      baseDefinition(
        {
          ANALYZE: {
            kind: "Agent",
            agent: "requirements-analyst",
            input: "analyze",
            transitions: [],
          },
        },
        "ANALYZE",
      ),
    );
    // The shape Temporal gives the workflow: an ActivityFailure whose cause
    // is the activity's own ApplicationFailure.
    const activityFailure = new Error("Activity task failed", {
      cause: new Error(
        "An earlier attempt of this step began the agent run; it is not started again.",
      ),
    });
    activityMocks.executeAgentActivity.mockRejectedValue(activityFailure);
    terminalActivityMocks.executeAgentActivity.mockRejectedValue(
      activityFailure,
    );

    await aegis_workflow({ workflow_id: "wf-1", input: {} });

    expect(activityMocks.publishEventActivity).toHaveBeenCalledWith(
      expect.objectContaining({
        event_type: "WorkflowIterationFailed",
        error:
          "Activity task failed: An earlier attempt of this step began the agent run; it is not started again.",
      }),
    );
  });

  it("routes an Agent state's failed execution to its on_failure transition", async () => {
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(
      baseDefinition(
        {
          DRAFT: {
            kind: "Agent",
            agent: "outreach-drafter",
            input: "draft",
            transitions: [
              { condition: "on_success", target: "SEND" },
              { condition: "on_failure", target: "REJECTED" },
            ],
          },
          SEND: {
            kind: "Action",
            action: "update_blackboard",
            args: { note: "echo send" },
            transitions: [],
          },
          REJECTED: {
            kind: "Action",
            action: "update_blackboard",
            args: { note: "echo rejected" },
            transitions: [],
          },
        },
        "DRAFT",
      ),
    );
    activityMocks.executeAgentActivity.mockResolvedValue({
      status: "failed",
      error: "Failed to execute task: Max retries exceeded",
    });

    const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

    const eventTypes = activityMocks.publishEventActivity.mock.calls.map(
      ([event]) => event.event_type,
    );
    expect(result.final_state).toBe("REJECTED");
    expect(result.status).toBe("completed");
    expect(
      eventTypes.filter((t) => t === "WorkflowIterationFailed"),
    ).toHaveLength(1);
    expect(activityMocks.publishEventActivity).toHaveBeenCalledWith(
      expect.objectContaining({
        event_type: "WorkflowIterationFailed",
        error:
          "Agent execution failed: Failed to execute task: Max retries exceeded",
      }),
    );
    expect(eventTypes).not.toContain("WorkflowExecutionFailed");
    expect(result.blackboard?.DRAFT).toEqual({
      status: "failed",
      error:
        "Agent execution failed: Failed to execute task: Max retries exceeded",
    });
    expect(result.blackboard?.note).toBe("echo rejected");
  });

  it("fails the run when an Agent state's execution fails and it declares no on_failure transition", async () => {
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(
      baseDefinition(
        {
          DRAFT: {
            kind: "Agent",
            agent: "outreach-drafter",
            input: "draft",
            transitions: [{ condition: "on_success", target: "SEND" }],
          },
          SEND: {
            kind: "Action",
            action: "update_blackboard",
            args: { note: "echo send" },
            transitions: [],
          },
        },
        "DRAFT",
      ),
    );
    activityMocks.executeAgentActivity.mockResolvedValue({
      status: "failed",
      error: "Failed to execute task: Max retries exceeded",
    });

    const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

    expect(result.status).toBe("failed");
    expect(result.final_state).toBe("DRAFT");
    expect(result.error).toBe(
      "Agent execution failed: Failed to execute task: Max retries exceeded",
    );
    expect(activityMocks.publishEventActivity).toHaveBeenCalledWith(
      expect.objectContaining({ event_type: "WorkflowExecutionFailed" }),
    );
  });

  it("stores Agent output under a nested output field and transitions out of PLAN on completion", async () => {
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(
      baseDefinition(
        {
          PLAN: {
            kind: "Agent",
            agent: "planner-agent",
            input: "plan",
            transitions: [{ condition: "on_success", target: "NEXT" }],
          },
          NEXT: {
            kind: "Action",
            action: "update_blackboard",
            args: { note: "echo {{PLAN.output.workflow_prompt}}" },
            transitions: [],
          },
        },
        "PLAN",
      ),
    );
    activityMocks.executeAgentActivity.mockResolvedValue({
      status: "completed",
      output: {
        workflow_prompt: "generate-workflow",
      },
      iterations: 1,
    });

    const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

    expect(result.status).toBe("completed");
    expect(result.final_state).toBe("NEXT");
    expect(result.blackboard?.PLAN?.output?.workflow_prompt).toBe(
      "generate-workflow",
    );
    expect(result.blackboard?.note).toBe("echo generate-workflow");
  });

  it("renders state.agent Handlebars template before passing agentId to activity", async () => {
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(
      baseDefinition(
        {
          GENERATE_CODE: {
            kind: "Agent",
            agent: "{{DISCOVER_OR_GENERATE_AGENT.output.agent_name}}",
            input: "write code",
            transitions: [],
          },
        },
        "GENERATE_CODE",
      ),
    );
    // Pre-populate the blackboard via definition context so the template resolves
    activityMocks.fetchWorkflowDefinition.mockResolvedValue({
      workflow_id: "wf-1",
      tenant_id: "local",
      name: "ci-workflow",
      version: "1.0.0",
      initial_state: "GENERATE_CODE",
      context: {
        DISCOVER_OR_GENERATE_AGENT: {
          output: { agent_name: "actual-agent-id" },
        },
      },
      states: {
        GENERATE_CODE: {
          kind: "Agent",
          agent: "{{DISCOVER_OR_GENERATE_AGENT.output.agent_name}}",
          input: "write code",
          transitions: [],
        },
      },
    });
    activityMocks.executeAgentActivity.mockResolvedValue({
      status: "completed",
      output: "generated",
      iterations: 1,
    });

    await aegis_workflow({ workflow_id: "wf-1", input: {} });

    expect(activityMocks.executeAgentActivity).toHaveBeenCalledWith(
      expect.objectContaining({
        agentId: "actual-agent-id",
      }),
    );
    // Confirm the raw template string was NOT passed through
    expect(activityMocks.executeAgentActivity).not.toHaveBeenCalledWith(
      expect.objectContaining({
        agentId: "{{DISCOVER_OR_GENERATE_AGENT.output.agent_name}}",
      }),
    );
  });

  it("renders ContainerRun image and command templates from blackboard", async () => {
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(
      baseDefinition(
        {
          EXECUTE_CODE: {
            kind: "ContainerRun",
            container_run_image: "{{input.container_image}}",
            container_run_command: [
              "{{input.runner}}",
              "/workspace/solution.{{input.language_ext}}",
            ],
            transitions: [],
          },
        },
        "EXECUTE_CODE",
      ),
    );
    activityMocks.executeContainerRunActivity.mockResolvedValue({
      exit_code: 0,
      stdout: "42",
      stderr: "",
      duration_ms: 100,
      attempts: 1,
    });

    const result = await aegis_workflow({
      workflow_id: "wf-1",
      input: {
        container_image: "python:3.11-slim",
        runner: "python",
        language_ext: "py",
      },
    });

    expect(result.status).toBe("completed");
    expect(activityMocks.executeContainerRunActivity).toHaveBeenCalledWith(
      expect.objectContaining({
        image: "python:3.11-slim",
        command: ["python", "/workspace/solution.py"],
      }),
    );
    // Confirm the raw template strings were NOT passed through
    expect(activityMocks.executeContainerRunActivity).not.toHaveBeenCalledWith(
      expect.objectContaining({
        image: "{{input.container_image}}",
      }),
    );
  });

  it("renders ParallelContainerRun image and command templates for each step", async () => {
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(
      baseDefinition(
        {
          EXECUTE_PARALLEL: {
            kind: "ParallelContainerRun",
            parallel_container_steps: [
              {
                name: "test-step",
                image: "{{input.container_image}}",
                command: [
                  "{{input.runner}}",
                  "/workspace/solution.{{input.language_ext}}",
                ],
              },
            ],
            parallel_container_completion: "all_succeed",
            transitions: [],
          },
        },
        "EXECUTE_PARALLEL",
      ),
    );
    activityMocks.executeParallelContainerRunActivity.mockResolvedValue({
      overall_success: true,
      completion: "all_succeed",
      succeeded: 1,
      failed: 0,
      results: [
        {
          name: "test-step",
          exit_code: 0,
          stdout: "ok",
          stderr: "",
          duration_ms: 50,
        },
      ],
    });

    const result = await aegis_workflow({
      workflow_id: "wf-1",
      input: {
        container_image: "python:3.11-slim",
        runner: "python",
        language_ext: "py",
      },
    });

    expect(result.status).toBe("completed");
    expect(
      activityMocks.executeParallelContainerRunActivity,
    ).toHaveBeenCalledWith(
      expect.objectContaining({
        steps: expect.arrayContaining([
          expect.objectContaining({
            image: "python:3.11-slim",
            command: ["python", "/workspace/solution.py"],
          }),
        ]),
      }),
    );
    // Confirm the raw template strings were NOT passed through
    expect(
      activityMocks.executeParallelContainerRunActivity,
    ).not.toHaveBeenCalledWith(
      expect.objectContaining({
        steps: expect.arrayContaining([
          expect.objectContaining({
            image: "{{input.container_image}}",
          }),
        ]),
      }),
    );
  });

  it("routes on_failure for ParallelContainerRun when aggregation fails", async () => {
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(
      baseDefinition(
        {
          TEST: {
            kind: "ParallelContainerRun",
            parallel_container_steps: [
              { name: "unit", image: "rust:1.75", command: ["cargo", "test"] },
              {
                name: "lint",
                image: "rust:1.75",
                command: ["cargo", "clippy"],
              },
            ],
            parallel_container_completion: "all_succeed",
            transitions: [
              { condition: "on_success", target: "PASS" },
              { condition: "on_failure", target: "FAIL" },
            ],
          },
          PASS: {
            kind: "Action",
            action: "update_blackboard",
            args: { note: "echo pass" },
            transitions: [],
          },
          FAIL: {
            kind: "Action",
            action: "update_blackboard",
            args: { note: "echo fail" },
            transitions: [],
          },
        },
        "TEST",
      ),
    );
    activityMocks.executeParallelContainerRunActivity.mockResolvedValue({
      overall_success: false,
      completion: "all_succeed",
      succeeded: 1,
      failed: 1,
      results: [
        {
          name: "unit",
          exit_code: 0,
          stdout: "ok",
          stderr: "",
          duration_ms: 12,
        },
        {
          name: "lint",
          exit_code: 2,
          stdout: "",
          stderr: "lint fail",
          duration_ms: 8,
        },
      ],
    });

    const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });
    expect(result.final_state).toBe("FAIL");
    expect(result.blackboard?.TEST?.status).toBe("failed");
  });

  // ITEM-737: a failed step whose failure no transition takes ends the run
  // failed (AEGIS ADR-015, Update of 2026-12-19, item 4: "a state that
  // declares none fails the run ... as any failed step does"; ADR-050 maps a
  // non-zero exit to failure), so a pipeline or schedule reads the run's
  // conclusion, not a "completed" over a step that exited 1.
  it("ends the run failed when its only ContainerRun exits non-zero in a terminal state", async () => {
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(
      baseDefinition(
        {
          PROBE: {
            kind: "ContainerRun",
            container_run_name: "probe",
            container_run_image: "curlimages/curl:8",
            container_run_command: ["curl", "-fsS", "https://example.com"],
            transitions: [],
          },
        },
        "PROBE",
      ),
    );
    activityMocks.executeContainerRunActivity.mockResolvedValue({
      exit_code: 1,
      stdout: "",
      stderr: "curl: (6) Could not resolve host: example.com",
      duration_ms: 10,
      attempts: 1,
    });

    const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

    expect(result.status).toBe("failed");
    expect(result.final_state).toBe("PROBE");
    expect(result.error).toBe(
      "state 'PROBE' failed and no transition took its failure: it exited 1: curl: (6) Could not resolve host: example.com",
    );
    expect(result.blackboard?.PROBE?.status).toBe("failed");
    expect(activityMocks.publishEventActivity).toHaveBeenCalledWith(
      expect.objectContaining({ event_type: "WorkflowExecutionFailed" }),
    );
    expect(activityMocks.publishEventActivity).not.toHaveBeenCalledWith(
      expect.objectContaining({ event_type: "WorkflowExecutionCompleted" }),
    );
  });

  it("ends the run failed when a failed ContainerRun matches none of its transitions", async () => {
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(
      baseDefinition(
        {
          BUILD: {
            kind: "ContainerRun",
            container_run_name: "build",
            container_run_image: "rust:1.75",
            container_run_command: ["cargo", "build"],
            transitions: [{ condition: "exit_code_zero", target: "DEPLOY" }],
          },
          DEPLOY: {
            kind: "Action",
            action: "update_blackboard",
            args: { note: "deployed" },
            transitions: [],
          },
        },
        "BUILD",
      ),
    );
    activityMocks.executeContainerRunActivity.mockResolvedValue({
      exit_code: 101,
      stdout: `${"compiling\n".repeat(200)}test parse ... FAILED\n`,
      stderr: "",
      duration_ms: 10,
      attempts: 1,
    });

    const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

    expect(result.status).toBe("failed");
    expect(result.error).toBe(
      `state 'BUILD' failed and no transition took its failure: it exited 101; its output ended: ${`${"compiling\n".repeat(200)}test parse ... FAILED`.slice(-500)}`,
    );
    expect(activityMocks.publishEventActivity).not.toHaveBeenCalledWith(
      expect.objectContaining({ event_type: "WorkflowExecutionCompleted" }),
    );
  });

  it("ends the run failed when a terminal ParallelContainerRun fails its completion", async () => {
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(
      baseDefinition(
        {
          TEST: {
            kind: "ParallelContainerRun",
            parallel_container_steps: [
              { name: "unit", image: "rust:1.75", command: ["cargo", "test"] },
              {
                name: "lint",
                image: "rust:1.75",
                command: ["cargo", "clippy"],
              },
            ],
            parallel_container_completion: "all_succeed",
            transitions: [],
          },
        },
        "TEST",
      ),
    );
    activityMocks.executeParallelContainerRunActivity.mockResolvedValue({
      overall_success: false,
      completion: "all_succeed",
      succeeded: 1,
      failed: 1,
      results: [
        {
          name: "unit",
          exit_code: 0,
          stdout: "ok",
          stderr: "",
          duration_ms: 12,
        },
        {
          name: "lint",
          exit_code: 2,
          stdout: "src/a.rs:3 unused",
          stderr: "lint fail",
          duration_ms: 8,
        },
      ],
    });

    const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

    expect(result.status).toBe("failed");
    expect(result.final_state).toBe("TEST");
    expect(result.error).toBe(
      "state 'TEST' failed and no transition took its failure: step 'lint' exited 2: lint fail; its output ended: src/a.rs:3 unused",
    );
    expect(activityMocks.publishEventActivity).toHaveBeenCalledWith(
      expect.objectContaining({ event_type: "WorkflowExecutionFailed" }),
    );
    expect(activityMocks.publishEventActivity).not.toHaveBeenCalledWith(
      expect.objectContaining({ event_type: "WorkflowExecutionCompleted" }),
    );
  });

  // A blocking child that did not complete did not do its state's work
  // (zaru ITEM-737).
  const callsAChild = (transitions: unknown[]) =>
    baseDefinition(
      {
        CHILD: {
          kind: "Subworkflow",
          subworkflow_id: "wf-child",
          subworkflow_mode: "blocking",
          transitions,
        },
        NOTIFY: {
          kind: "Action",
          action: "update_blackboard",
          args: { note: "the child did not complete" },
          transitions: [],
        },
      } as any,
      "CHILD",
    );

  it.each([
    ["cancelled", "superseded by exec-3"],
    ["timed_out", "over its limit"],
    ["failed", "state 'BUILD' failed"],
  ])(
    "ends the run failed when its blocking subworkflow ends %s",
    async (status, error) => {
      activityMocks.fetchWorkflowDefinition.mockResolvedValue(callsAChild([]));
      groupMocks.executeChild.mockReset();
      groupMocks.executeChild.mockResolvedValue({ status, error });

      const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

      expect(result.status).toBe("failed");
      expect(result.final_state).toBe("CHILD");
      expect(result.error).toContain(error);
      expect(result.blackboard?.CHILD_result?.status).toBe(status);
      expect(activityMocks.publishEventActivity).toHaveBeenCalledWith(
        expect.objectContaining({ event_type: "WorkflowExecutionFailed" }),
      );
      expect(activityMocks.publishEventActivity).not.toHaveBeenCalledWith(
        expect.objectContaining({ event_type: "WorkflowExecutionCompleted" }),
      );
    },
  );

  it("takes a cancelled subworkflow's on_failure transition", async () => {
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(
      callsAChild([{ condition: "on_failure", target: "NOTIFY" }]),
    );
    groupMocks.executeChild.mockReset();
    groupMocks.executeChild.mockResolvedValue({
      status: "cancelled",
      error: "superseded by exec-3",
    });

    const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

    expect(result.status).toBe("completed");
    expect(result.final_state).toBe("NOTIFY");
  });

  // A child that ends with an error answers nothing: Temporal throws where the
  // state waits for it. Its failure is the state's all the same (ADR-065 D5).
  const childThrows = () => {
    groupMocks.executeChild.mockReset();
    groupMocks.executeChild.mockRejectedValue(
      new Error("Child Workflow execution failed", {
        cause: new Error("the child was refused"),
      }),
    );
  };

  it("takes the on_failure transition of a subworkflow that ended with an error", async () => {
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(
      callsAChild([{ condition: "on_failure", target: "NOTIFY" }]),
    );
    childThrows();

    const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

    expect(result.status).toBe("completed");
    expect(result.final_state).toBe("NOTIFY");
    // The result key says how this child ended, never an earlier one's answer.
    const failed = {
      status: "failed",
      error: "the subworkflow 'wf-child' failed: the child was refused",
    };
    expect(result.blackboard?.CHILD_result).toEqual(failed);
    expect(result.blackboard?.CHILD).toEqual(failed);
    expect(activityMocks.publishEventActivity).toHaveBeenCalledWith(
      expect.objectContaining({ event_type: "SubworkflowFailed" }),
    );
    expect(activityMocks.publishEventActivity).not.toHaveBeenCalledWith(
      expect.objectContaining({ event_type: "WorkflowExecutionFailed" }),
    );
  });

  it("ends the run failed when no transition takes a subworkflow's error", async () => {
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(callsAChild([]));
    childThrows();

    const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

    expect(result.status).toBe("failed");
    expect(result.final_state).toBe("CHILD");
    expect(result.error).toContain(
      "state 'CHILD' failed and no transition took its failure",
    );
    expect(result.error).toContain("the child was refused");
  });

  // An older worker ended the run here, and its history holds that end.
  it("ends the run as an older worker did on a subworkflow's error", async () => {
    patchModel.passedBefore.add("subworkflow-error-taken:CHILD:1");
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(
      callsAChild([{ condition: "on_failure", target: "NOTIFY" }]),
    );
    childThrows();

    try {
      const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

      expect(result.status).toBe("failed");
      expect(result.final_state).toBe("CHILD");
      expect(result.error).toBe("the child was refused");
    } finally {
      patchModel.passedBefore.clear();
    }
  });

  // A child nobody waits for has done its state's work once it is started
  // (ADR-065 D2).
  describe("a child the run does not wait for", () => {
    const startsAChild = () => {
      const definition = callsAChild([
        { condition: "on_success", target: "NOTIFY" },
      ]);
      (definition.states.CHILD as any).subworkflow_mode = "fire_and_forget";
      activityMocks.fetchWorkflowDefinition.mockResolvedValue(definition);
      groupMocks.startChild.mockReset();
      groupMocks.startChild.mockResolvedValue(undefined);
    };

    it("takes the state's on_success transition once it is started", async () => {
      startsAChild();

      const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

      expect(groupMocks.startChild).toHaveBeenCalledTimes(1);
      expect(result.status).toBe("completed");
      expect(result.final_state).toBe("NOTIFY");
      expect(result.blackboard?.CHILD).toEqual({
        status: "success",
        child_execution_id: "child-1",
        mode: "fire_and_forget",
      });
    });

    // On an older worker the run ended here, and its history holds that end.
    it("ends the run where an older worker ended it", async () => {
      patchModel.passedBefore.add("subworkflow-started:CHILD:1");
      startsAChild();

      try {
        const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

        expect(result.status).toBe("completed");
        expect(result.blackboard).not.toHaveProperty("NOTIFY");
      } finally {
        patchModel.passedBefore.clear();
      }
    });
  });

  it("writes a subworkflow's answer under its result key and nowhere else", async () => {
    const answer = {
      status: "completed",
      final_output: { verdict: "good" },
      blackboard: { only_the_childs: true },
    };
    const definition = callsAChild([]);
    (definition.states.CHILD as any).subworkflow_result_key = "child_output";
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(definition);
    groupMocks.executeChild.mockReset();
    groupMocks.executeChild.mockResolvedValue(answer);

    const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

    expect(result.status).toBe("completed");
    expect(result.blackboard?.child_output).toEqual(answer);
    expect(result.blackboard).not.toHaveProperty("only_the_childs");
    expect(result.blackboard).not.toHaveProperty("final_output");
    expect(
      activityMocks.publishEventActivity.mock.calls.map(
        ([event]) => event.event_type,
      ),
    ).toEqual([
      "WorkflowExecutionStarted",
      "WorkflowStateEntered",
      "SubworkflowTriggered",
      "SubworkflowCompleted",
      "WorkflowStateExited",
      "WorkflowExecutionCompleted",
    ]);
  });

  it("ends the run completed when its blocking subworkflow completes", async () => {
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(callsAChild([]));
    groupMocks.executeChild.mockReset();
    groupMocks.executeChild.mockResolvedValue({ status: "completed" });

    const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

    expect(result.status).toBe("completed");
    expect(result.final_state).toBe("CHILD");
  });

  // Temporal repeats a run on the worker that takes it over: what an older
  // worker went on from is gone on from again, or the run stands still.
  it("goes on as an older worker did from a subworkflow that ended cancelled", async () => {
    patchModel.passedBefore.add("subworkflow-not-completed:CHILD:1");
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(callsAChild([]));
    groupMocks.executeChild.mockReset();
    groupMocks.executeChild.mockResolvedValue({ status: "cancelled" });

    try {
      const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

      expect(result.status).toBe("completed");
    } finally {
      patchModel.passedBefore.clear();
    }
  });

  it("still ends the run completed when a failed ContainerRun's on_failure transition is taken", async () => {
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(
      baseDefinition(
        {
          BUILD: {
            kind: "ContainerRun",
            container_run_name: "build",
            container_run_image: "rust:1.75",
            container_run_command: ["cargo", "build"],
            transitions: [{ condition: "on_failure", target: "NOTIFY" }],
          },
          NOTIFY: {
            kind: "Action",
            action: "update_blackboard",
            args: { note: "build failed" },
            transitions: [],
          },
        },
        "BUILD",
      ),
    );
    activityMocks.executeContainerRunActivity.mockResolvedValue({
      exit_code: 2,
      stdout: "",
      stderr: "compile failed",
      duration_ms: 10,
      attempts: 1,
    });

    const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

    expect(result.status).toBe("completed");
    expect(result.final_state).toBe("NOTIFY");
    expect(result.blackboard?.BUILD?.status).toBe("failed");
  });

  it("still ends the run completed when a failed ParallelContainerRun's on_failure transition is taken", async () => {
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(
      baseDefinition(
        {
          TEST: {
            kind: "ParallelContainerRun",
            parallel_container_steps: [
              { name: "unit", image: "rust:1.75", command: ["cargo", "test"] },
            ],
            parallel_container_completion: "all_succeed",
            transitions: [{ condition: "on_failure", target: "NOTIFY" }],
          },
          NOTIFY: {
            kind: "Action",
            action: "update_blackboard",
            args: { note: "tests failed" },
            transitions: [],
          },
        },
        "TEST",
      ),
    );
    activityMocks.executeParallelContainerRunActivity.mockResolvedValue({
      overall_success: false,
      completion: "all_succeed",
      succeeded: 0,
      failed: 1,
      results: [
        {
          name: "unit",
          exit_code: 1,
          stdout: "",
          stderr: "1 failed",
          duration_ms: 12,
        },
      ],
    });

    const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

    expect(result.status).toBe("completed");
    expect(result.final_state).toBe("NOTIFY");
    expect(result.blackboard?.TEST?.status).toBe("failed");
  });
});

describe("INTENT_INPUTS env var precedence regression", () => {
  beforeEach(() => {
    for (const fn of Object.values(activityMocks)) {
      fn.mockReset();
    }
    for (const fn of Object.values(terminalActivityMocks)) {
      fn.mockReset();
    }
    executeAgentRpcMock.mockReset();
    activityMocks.publishEventActivity.mockResolvedValue(undefined);
  });

  it("does not overwrite workflow-defined INTENT_INPUTS with the full input object", async () => {
    // Regression: when a workflow template sets
    //   container_run_env: { INTENT_INPUTS: "{{{input.inputs_json}}}" }
    // the ADR-092 fallback was unconditionally overwriting it with
    // JSON.stringify(blackboard.input) — which includes container_image,
    // language, runner, etc., not just the user's inputs.
    const userInputs = JSON.stringify({ x: 42, name: "test" });
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(
      baseDefinition(
        {
          EXECUTE_CODE: {
            kind: "ContainerRun",
            container_run_name: "run",
            container_run_image: "python:3.12-slim",
            container_run_command: ["python3", "/workspace/solution.py"],
            container_run_env: {
              INTENT_INPUTS: "{{{input.inputs_json}}}",
            },
            transitions: [],
          },
        },
        "EXECUTE_CODE",
      ),
    );
    activityMocks.executeContainerRunActivity.mockResolvedValue({
      exit_code: 0,
      stdout: "ok",
      stderr: "",
      duration_ms: 50,
      attempts: 1,
    });

    await aegis_workflow({
      workflow_id: "wf-1",
      input: {
        container_image: "python:3.12-slim",
        language: "python",
        runner: "python3",
        inputs_json: userInputs,
      },
    });

    const call = activityMocks.executeContainerRunActivity.mock.calls[0][0];
    // INTENT_INPUTS must be the rendered template value (just user inputs),
    // NOT JSON.stringify of the entire input object
    expect(call.env.INTENT_INPUTS).toBe(userInputs);
  });

  it("falls back to ADR-092 injection when workflow does not define INTENT_INPUTS", async () => {
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(
      baseDefinition(
        {
          EXECUTE_CODE: {
            kind: "ContainerRun",
            container_run_name: "run",
            container_run_image: "python:3.12-slim",
            container_run_command: ["python3", "/workspace/solution.py"],
            transitions: [],
          },
        },
        "EXECUTE_CODE",
      ),
    );
    activityMocks.executeContainerRunActivity.mockResolvedValue({
      exit_code: 0,
      stdout: "ok",
      stderr: "",
      duration_ms: 50,
      attempts: 1,
    });

    const inputPayload = { language: "python", runner: "python3" };
    await aegis_workflow({
      workflow_id: "wf-1",
      input: inputPayload,
    });

    const call = activityMocks.executeContainerRunActivity.mock.calls[0][0];
    // When no workflow-level INTENT_INPUTS exists, the ADR-092 fallback
    // should inject the full input object
    expect(call.env.INTENT_INPUTS).toBe(JSON.stringify(inputPayload));
  });
});

describe("output handler execution ID regression", () => {
  beforeEach(() => {
    for (const fn of Object.values(activityMocks)) {
      fn.mockReset();
    }
    for (const fn of Object.values(terminalActivityMocks)) {
      fn.mockReset();
    }
    executeAgentRpcMock.mockReset();
    activityMocks.publishEventActivity.mockResolvedValue(undefined);
    activityMocks.executeOutputHandlerActivity.mockResolvedValue(undefined);
  });

  it("passes agent execution_id to output handler for Agent states", async () => {
    const agentExecId = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee";
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(
      baseDefinition({
        BUILD: {
          kind: "Agent",
          agent: "writer-agent",
          input: "write something",
          transitions: [],
          output_handler: {
            type: "webhook",
            url: "http://localhost:9999/hook",
            method: "POST",
            headers: {},
            required: false,
          },
        },
      }),
    );
    activityMocks.executeAgentActivity.mockResolvedValue({
      status: "completed",
      output: "written content",
      iterations: 1,
      execution_id: agentExecId,
    });

    await aegis_workflow({ workflow_id: "wf-1", input: {} });

    expect(activityMocks.executeOutputHandlerActivity).toHaveBeenCalledTimes(1);
    const call = activityMocks.executeOutputHandlerActivity.mock.calls[0][0];
    expect(call.workflowExecutionId).toBe("exec-123");
    expect(call.executionId).toBe(agentExecId);
  });

  it("passes empty executionId to output handler for ContainerRun states", async () => {
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(
      baseDefinition({
        BUILD: {
          kind: "ContainerRun",
          container_run_name: "build",
          container_run_image: "rust:1.75",
          container_run_command: ["cargo", "build"],
          transitions: [],
          output_handler: {
            type: "webhook",
            url: "http://localhost:9999/hook",
            method: "POST",
            headers: {},
            required: false,
          },
        },
      }),
    );
    activityMocks.executeContainerRunActivity.mockResolvedValue({
      exit_code: 0,
      stdout: "ok",
      stderr: "",
      duration_ms: 100,
      attempts: 1,
    });

    await aegis_workflow({ workflow_id: "wf-1", input: {} });

    expect(activityMocks.executeOutputHandlerActivity).toHaveBeenCalledTimes(1);
    const call = activityMocks.executeOutputHandlerActivity.mock.calls[0][0];
    expect(call.workflowExecutionId).toBe("exec-123");
    expect(call.executionId).toBe("");
  });

  it("passes empty executionId when agent result has no execution_id", async () => {
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(
      baseDefinition({
        BUILD: {
          kind: "Agent",
          agent: "writer-agent",
          input: "write something",
          transitions: [],
          output_handler: {
            type: "webhook",
            url: "http://localhost:9999/hook",
            method: "POST",
            headers: {},
            required: false,
          },
        },
      }),
    );
    // Simulate agent result WITHOUT execution_id (e.g. synthesized terminal event)
    activityMocks.executeAgentActivity.mockResolvedValue({
      status: "completed",
      output: "written content",
      iterations: 1,
    });

    await aegis_workflow({ workflow_id: "wf-1", input: {} });

    expect(activityMocks.executeOutputHandlerActivity).toHaveBeenCalledTimes(1);
    const call = activityMocks.executeOutputHandlerActivity.mock.calls[0][0];
    expect(call.workflowExecutionId).toBe("exec-123");
    expect(call.executionId).toBe("");
  });
});

describe("Handlebars keys helper", () => {
  it("keys helper extracts object keys as JSON array", async () => {
    // The keys helper is registered at module load. To exercise it end-to-end
    // we run a workflow that uses {{{keys ...}}} in a template and verify the
    // rendered output reaches the activity.
    for (const fn of Object.values(activityMocks)) {
      fn.mockReset();
    }
    activityMocks.publishEventActivity.mockResolvedValue(undefined);
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(
      baseDefinition(
        {
          CHECK: {
            kind: "Action",
            action: "update_blackboard",
            args: { note: "echo {{{keys input.inputs}}}" },
            transitions: [],
          },
        },
        "CHECK",
      ),
    );

    const result = await aegis_workflow({
      workflow_id: "wf-1",
      input: { inputs: { a: 1, b: 2 } },
    });

    expect(result.blackboard?.note).toBe('echo ["a","b"]');
  });

  it("keys helper parses JSON string inputs and extracts keys", async () => {
    for (const fn of Object.values(activityMocks)) {
      fn.mockReset();
    }
    activityMocks.publishEventActivity.mockResolvedValue(undefined);
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(
      baseDefinition(
        {
          CHECK: {
            kind: "Action",
            action: "update_blackboard",
            args: { note: "echo {{{keys input.inputs}}}" },
            transitions: [],
          },
        },
        "CHECK",
      ),
    );

    const result = await aegis_workflow({
      workflow_id: "wf-1",
      input: { inputs: '{"log":"hello","level":"info"}' },
    });

    expect(result.blackboard?.note).toBe('echo ["log","level"]');
  });

  it("keys helper returns empty array for invalid JSON strings", async () => {
    for (const fn of Object.values(activityMocks)) {
      fn.mockReset();
    }
    activityMocks.publishEventActivity.mockResolvedValue(undefined);
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(
      baseDefinition(
        {
          CHECK: {
            kind: "Action",
            action: "update_blackboard",
            args: { note: "echo {{{keys input.inputs}}}" },
            transitions: [],
          },
        },
        "CHECK",
      ),
    );

    const result = await aegis_workflow({
      workflow_id: "wf-1",
      input: { inputs: "not-valid-json" },
    });

    expect(result.blackboard?.note).toBe("echo []");
  });

  it("keys helper returns empty array for non-object values", async () => {
    for (const fn of Object.values(activityMocks)) {
      fn.mockReset();
    }
    activityMocks.publishEventActivity.mockResolvedValue(undefined);
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(
      baseDefinition(
        {
          CHECK: {
            kind: "Action",
            action: "update_blackboard",
            args: { note: "echo {{{keys input.missing}}}" },
            transitions: [],
          },
        },
        "CHECK",
      ),
    );

    const result = await aegis_workflow({
      workflow_id: "wf-1",
      input: {},
    });

    expect(result.blackboard?.note).toBe("echo []");
  });
});

describe("per-agent temperature threading", () => {
  beforeEach(() => {
    for (const fn of Object.values(activityMocks)) {
      fn.mockReset();
    }
    for (const fn of Object.values(terminalActivityMocks)) {
      fn.mockReset();
    }
    executeAgentRpcMock.mockReset();
    activityMocks.publishEventActivity.mockResolvedValue(undefined);
  });

  it("threads state-level temperature to executeAgentActivity", async () => {
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(
      baseDefinition(
        {
          GENERATE: {
            kind: "Agent",
            agent: "creative-agent",
            input: "write a poem",
            temperature: 0.9,
            transitions: [],
          },
        },
        "GENERATE",
      ),
    );
    activityMocks.executeAgentActivity.mockResolvedValue({
      status: "completed",
      output: "a poem",
      iterations: 1,
    });

    await aegis_workflow({ workflow_id: "wf-1", input: {} });

    expect(activityMocks.executeAgentActivity).toHaveBeenCalledWith(
      expect.objectContaining({
        agentId: "creative-agent",
        temperature: 0.9,
      }),
    );
  });

  it("omits temperature when not set on state", async () => {
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(
      baseDefinition(
        {
          BUILD: {
            kind: "Agent",
            agent: "builder-agent",
            input: "build it",
            transitions: [],
          },
        },
        "BUILD",
      ),
    );
    activityMocks.executeAgentActivity.mockResolvedValue({
      status: "completed",
      output: "built",
      iterations: 1,
    });

    await aegis_workflow({ workflow_id: "wf-1", input: {} });

    const call = activityMocks.executeAgentActivity.mock.calls[0][0];
    expect(call.temperature).toBeUndefined();
  });
});

describe("output handler wiring", () => {
  beforeEach(() => {
    for (const fn of Object.values(activityMocks)) {
      fn.mockReset();
    }
    for (const fn of Object.values(terminalActivityMocks)) {
      fn.mockReset();
    }
    executeAgentRpcMock.mockReset();
    activityMocks.publishEventActivity.mockResolvedValue(undefined);
  });

  it("ContainerRun state with output handler replaces stdout with handler result", async () => {
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(
      baseDefinition({
        BUILD: {
          kind: "ContainerRun",
          container_run_name: "build",
          container_run_image: "rust:1.75",
          container_run_command: ["cargo", "build"],
          transitions: [],
          output_handler: {
            type: "webhook",
            url: "http://localhost:9999/format",
            method: "POST",
            headers: {},
            required: false,
          },
        },
      }),
    );
    activityMocks.executeContainerRunActivity.mockResolvedValue({
      exit_code: 0,
      stdout: "raw-container-stdout",
      stderr: "",
      duration_ms: 100,
      attempts: 1,
    });
    activityMocks.executeOutputHandlerActivity.mockResolvedValue(
      "formatted-by-handler",
    );

    const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });
    const build = result.blackboard?.BUILD;

    expect(result.status).toBe("completed");
    expect(build?.stdout).toBe("formatted-by-handler");
    expect(build?.output?.stdout).toBe("formatted-by-handler");
  });

  it("Agent state with output handler merges handler result into output", async () => {
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(
      baseDefinition(
        {
          GENERATE: {
            kind: "Agent",
            agent: "writer-agent",
            input: "write something",
            transitions: [],
            output_handler: {
              type: "webhook",
              url: "http://localhost:9999/format",
              method: "POST",
              headers: {},
              required: false,
            },
          },
        },
        "GENERATE",
      ),
    );
    activityMocks.executeAgentActivity.mockResolvedValue({
      status: "completed",
      output: "raw-agent-output",
      iterations: 1,
      execution_id: "agent-exec-1",
    });
    activityMocks.executeOutputHandlerActivity.mockResolvedValue(
      "handler-formatted-output",
    );

    const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });
    const gen = result.blackboard?.GENERATE;

    expect(result.status).toBe("completed");
    expect(gen?.output).toBe("handler-formatted-output");
  });

  it("output handler failure with required: true transitions to failure", async () => {
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(
      baseDefinition({
        BUILD: {
          kind: "ContainerRun",
          container_run_name: "build",
          container_run_image: "rust:1.75",
          container_run_command: ["cargo", "build"],
          transitions: [],
          output_handler: {
            type: "webhook",
            url: "http://localhost:9999/format",
            method: "POST",
            headers: {},
            required: true,
          },
        },
      }),
    );
    activityMocks.executeContainerRunActivity.mockResolvedValue({
      exit_code: 0,
      stdout: "ok",
      stderr: "",
      duration_ms: 100,
      attempts: 1,
    });
    activityMocks.executeOutputHandlerActivity.mockRejectedValue(
      new Error("Handler webhook failed"),
    );

    const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

    expect(result.status).toBe("failed");
    expect(result.error).toContain("Handler webhook failed");
  });

  it("output handler failure with required: false preserves raw output and continues", async () => {
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(
      baseDefinition({
        BUILD: {
          kind: "ContainerRun",
          container_run_name: "build",
          container_run_image: "rust:1.75",
          container_run_command: ["cargo", "build"],
          transitions: [],
          output_handler: {
            type: "webhook",
            url: "http://localhost:9999/format",
            method: "POST",
            headers: {},
            required: false,
          },
        },
      }),
    );
    activityMocks.executeContainerRunActivity.mockResolvedValue({
      exit_code: 0,
      stdout: "raw-output-preserved",
      stderr: "",
      duration_ms: 100,
      attempts: 1,
    });
    activityMocks.executeOutputHandlerActivity.mockRejectedValue(
      new Error("Handler failed"),
    );

    const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });
    const build = result.blackboard?.BUILD;

    expect(result.status).toBe("completed");
    expect(build?.stdout).toBe("raw-output-preserved");
    expect(build?.output?.stdout).toBe("raw-output-preserved");
  });
});

describe("the texts a run renders", () => {
  const MIB = 1024 * 1024;

  beforeEach(() => {
    for (const fn of Object.values(activityMocks)) {
      fn.mockReset();
    }
    for (const fn of Object.values(terminalActivityMocks)) {
      fn.mockReset();
    }
    activityMocks.publishEventActivity.mockResolvedValue(undefined);
    activityMocks.executeContainerRunActivity.mockResolvedValue({
      exit_code: 0,
      stdout: "ok",
      stderr: "",
      duration_ms: 10,
      attempts: 1,
    });
  });

  afterEach(() => patchModel.passedBefore.clear());

  function stepWithText() {
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(
      baseDefinition({
        BUILD: {
          kind: "ContainerRun",
          container_run_name: "build",
          container_run_image: "alpine",
          container_run_command: ["true"],
          // Without its own, the step gets the whole input a second time.
          container_run_env: { PART: "{{input.part}}", INTENT_INPUTS: "{}" },
          transitions: [],
        },
      }),
    );
  }

  it("asks for a step whose texts are within the limit", async () => {
    stepWithText();
    const part = "x".repeat(1.5 * MIB - 1000);

    const result = await aegis_workflow({
      workflow_id: "wf-1",
      input: { part },
    });

    expect(result.status).toBe("completed");
    const [asked] = activityMocks.executeContainerRunActivity.mock.calls[0];
    expect(asked.env.PART).toHaveLength(part.length);
  });

  it("ends the run failed before a step whose texts are over the limit is asked for", async () => {
    stepWithText();

    const result = await aegis_workflow({
      workflow_id: "wf-1",
      input: { part: "x".repeat(1.5 * MIB + 1) },
    });

    expect(result.status).toBe("failed");
    expect(result.error).toContain(`larger than ${1.5 * MIB} bytes`);
    expect(activityMocks.executeContainerRunActivity).not.toHaveBeenCalled();
  });

  it("repeats a step an older worker already asked for", async () => {
    patchModel.passedBefore.add("templates-within-limits:1");
    stepWithText();
    const part = "x".repeat(1.5 * MIB + 1);

    const result = await aegis_workflow({
      workflow_id: "wf-1",
      input: { part },
    });

    expect(result.status).toBe("completed");
    const [asked] = activityMocks.executeContainerRunActivity.mock.calls[0];
    expect(asked.env.PART).toHaveLength(part.length);
  });

  it("asks for one number for a repeated step, whatever texts stand beside the long one", async () => {
    patchModel.passedBefore.add("templates-within-limits:1");
    stepWithText();
    const marks: string[] = [];
    patchModel.asked = (mark) => marks.push(mark);

    try {
      await aegis_workflow({
        workflow_id: "wf-1",
        input: { part: "x".repeat(1.5 * MIB + 1) },
      });
    } finally {
      patchModel.asked = undefined;
    }

    const asked = marks.filter((mark) =>
      mark.startsWith("templates-within-limits"),
    );
    expect([...new Set(asked)]).toEqual(["templates-within-limits:1"]);
  });

  it("refuses the long text of the step after a repeated one", async () => {
    patchModel.passedBefore.add("templates-within-limits:1");
    const state = (name: string, target?: string) => ({
      kind: "ContainerRun" as const,
      container_run_name: name,
      container_run_image: "alpine",
      container_run_command: ["true"],
      container_run_env: { PART: "{{input.part}}", INTENT_INPUTS: "{}" },
      transitions: target ? [{ condition: "always" as const, target }] : [],
    });
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(
      baseDefinition({ BUILD: state("build", "NEXT"), NEXT: state("next") }),
    );

    const result = await aegis_workflow({
      workflow_id: "wf-1",
      input: { part: "x".repeat(1.5 * MIB + 1) },
    });

    expect(result.status).toBe("failed");
    expect(result.error).toContain(`larger than ${1.5 * MIB} bytes`);
    const names = activityMocks.executeContainerRunActivity.mock.calls.map(
      ([asked]) => asked.name,
    );
    expect(names).toEqual(["build"]);
  });

  it("asks for no mark while its texts are within the limits", async () => {
    stepWithText();
    const marks: string[] = [];
    patchModel.asked = (mark) => marks.push(mark);

    try {
      await aegis_workflow({ workflow_id: "wf-1", input: { part: "x" } });
    } finally {
      patchModel.asked = undefined;
    }

    expect(
      marks.filter((mark) => mark.startsWith("templates-within-limits")),
    ).toEqual([]);
  });

  it("ends the run failed when a feedback that holds itself grows over the limit", async () => {
    const state = (target: string) => ({
      kind: "Action" as const,
      action: "update_blackboard",
      transitions: [
        {
          condition: "always" as const,
          target,
          feedback: "{{{default human.feedback 'x'}}}".repeat(20),
        },
      ],
    });
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(
      baseDefinition({ A: state("B"), B: state("A") }, "A"),
    );

    const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

    // 20, 400, 8000, 160000 characters, and then too many.
    expect(result.status).toBe("failed");
    expect(result.error).toContain(`larger than ${MIB} bytes`);
    expect(result.iterations).toBe(5);
    expect(result.blackboard?.human?.feedback).toHaveLength(160_000);
  });

  it("holds what one update_blackboard state writes to a limit", async () => {
    const write = (keys: number) => ({
      A: {
        kind: "Action" as const,
        action: "update_blackboard",
        args: Object.fromEntries(
          Array.from({ length: keys }, (_, i) => [`k${i}`, "{{input.part}}"]),
        ),
        transitions: [],
      },
    });
    const input = { part: "x".repeat(MIB / 4) };

    activityMocks.fetchWorkflowDefinition.mockResolvedValue(
      baseDefinition(write(3), "A"),
    );
    const within = await aegis_workflow({ workflow_id: "wf-1", input });
    expect(within.status).toBe("completed");

    activityMocks.fetchWorkflowDefinition.mockResolvedValue(
      baseDefinition(write(5), "A"),
    );
    const over = await aegis_workflow({ workflow_id: "wf-1", input });
    expect(over.status).toBe("failed");
    expect(over.error).toContain("update_blackboard");
    expect(over.blackboard?.k0).toBeUndefined();
  });

  it("holds what the update_blackboard states of a run keep to a limit", async () => {
    // Ten states each write a text; written to one key, only the last is kept.
    const states = (key: (i: number) => string) =>
      Object.fromEntries(
        Array.from({ length: 10 }, (_, i) => [
          `S${i}`,
          {
            kind: "Action" as const,
            action: "update_blackboard",
            args: { [key(i)]: "{{input.part}}" },
            transitions:
              i < 9
                ? [{ condition: "always" as const, target: `S${i + 1}` }]
                : [],
          },
        ]),
      );
    const input = { part: "x".repeat(MIB - 1000) };

    activityMocks.fetchWorkflowDefinition.mockResolvedValue(
      baseDefinition(states(() => "same"), "S0"),
    );
    const within = await aegis_workflow({ workflow_id: "wf-1", input });
    expect(within.status).toBe("completed");

    activityMocks.fetchWorkflowDefinition.mockResolvedValue(
      baseDefinition(
        states((i) => `k${i}`),
        "S0",
      ),
    );
    const over = await aegis_workflow({ workflow_id: "wf-1", input });
    expect(over.status).toBe("failed");
    expect(over.error).toContain("update_blackboard");
  });
});

describe("output template evaluation", () => {
  beforeEach(() => {
    for (const fn of Object.values(activityMocks)) {
      fn.mockReset();
    }
    for (const fn of Object.values(terminalActivityMocks)) {
      fn.mockReset();
    }
    executeAgentRpcMock.mockReset();
    activityMocks.publishEventActivity.mockResolvedValue(undefined);
  });

  it("renders output_template Handlebars expressions from blackboard into final_output", async () => {
    activityMocks.fetchWorkflowDefinition.mockResolvedValue({
      ...baseDefinition({
        BUILD: {
          kind: "ContainerRun",
          container_run_name: "build",
          container_run_image: "rust:1.75",
          container_run_command: ["cargo", "build"],
          transitions: [],
        },
      }),
      output_template: {
        result: "{{BUILD.stdout}}",
        exit: "{{BUILD.exit_code}}",
      },
    });
    activityMocks.executeContainerRunActivity.mockResolvedValue({
      exit_code: 0,
      stdout: "build-ok",
      stderr: "",
      duration_ms: 120,
      attempts: 1,
    });

    const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

    expect(result.status).toBe("completed");
    expect(result.final_output).toBeDefined();
    expect(result.final_output?.result).toBe("build-ok");
    expect(result.final_output?.exit).toBe("0");
  });

  it("coerces output_template integer type from rendered string to number", async () => {
    activityMocks.fetchWorkflowDefinition.mockResolvedValue({
      ...baseDefinition(
        {
          COMPUTE: {
            kind: "ContainerRun",
            container_run_name: "compute",
            container_run_image: "python:3.12",
            container_run_command: ["python", "-c", "print(42)"],
            transitions: [],
          },
        },
        "COMPUTE",
      ),
      output_template: {
        answer: "{{COMPUTE.stdout}}",
      },
      output_schema: {
        type: "object",
        properties: {
          answer: { type: "integer" },
        },
      },
    });
    activityMocks.executeContainerRunActivity.mockResolvedValue({
      exit_code: 0,
      stdout: "42",
      stderr: "",
      duration_ms: 50,
      attempts: 1,
    });

    const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

    expect(result.final_output?.answer).toBe(42);
    expect(typeof result.final_output?.answer).toBe("number");
  });

  it("coerces boolean and object types correctly via output_schema", async () => {
    activityMocks.fetchWorkflowDefinition.mockResolvedValue({
      ...baseDefinition(
        {
          CHECK: {
            kind: "ContainerRun",
            container_run_name: "check",
            container_run_image: "alpine",
            container_run_command: ["echo", "true"],
            transitions: [],
          },
        },
        "CHECK",
      ),
      output_template: {
        passed: "{{CHECK.stdout}}",
        metadata: '{"passed": {{CHECK.stdout}} }',
      },
      output_schema: {
        type: "object",
        properties: {
          passed: { type: "boolean" },
          metadata: { type: "object" },
        },
      },
    });
    activityMocks.executeContainerRunActivity.mockResolvedValue({
      exit_code: 0,
      stdout: "true",
      stderr: "",
      duration_ms: 10,
      attempts: 1,
    });

    const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

    expect(result.final_output?.passed).toBe(true);
    expect(typeof result.final_output?.passed).toBe("boolean");
    expect(result.final_output?.metadata).toEqual({ passed: true });
  });

  /** A run of one step that prints `stdout`, whose workflow declares `output`. */
  const runPrinting = (
    stdout: string,
    output: Pick<
      TemporalWorkflowDefinition,
      "output_template" | "output_schema"
    > = {},
  ) => {
    activityMocks.fetchWorkflowDefinition.mockResolvedValue({
      ...baseDefinition(
        {
          COUNT: {
            kind: "ContainerRun",
            container_run_name: "count",
            container_run_image: "alpine",
            container_run_command: ["count"],
            transitions: [],
          },
        },
        "COUNT",
      ),
      ...output,
    });
    activityMocks.executeContainerRunActivity.mockResolvedValue({
      exit_code: 0,
      stdout,
      stderr: "",
      duration_ms: 10,
      attempts: 1,
    });
    return aegis_workflow({ workflow_id: "wf-1", input: {} });
  };

  it.each([
    [
      "an integer that is no number",
      { count: "{{COUNT.stdout}}" },
      { type: "object", properties: { count: { type: "integer" } } },
      /output "count".*integer.*not a number/,
    ],
    [
      "a number that is no number",
      { count: "{{COUNT.stdout}}" },
      { type: "object", properties: { count: { type: "number" } } },
      /output "count".*number.*not a number/,
    ],
    [
      "a required output the template does not have",
      { count: "{{COUNT.stdout}}" },
      { type: "object", required: ["count", "summary"] },
      /output_schema.*"summary"/,
    ],
    [
      "an object declared where the text is a list",
      { count: '["{{COUNT.stdout}}"]' },
      { type: "object", properties: { count: { type: "object" } } },
      /output_schema.*\/count.*object/,
    ],
  ])(
    "ends the run failed for %s, without the text itself",
    async (_, output_template, output_schema, sentence) => {
      const result = await runPrinting("many-secret", {
        output_template,
        output_schema,
      });

      expect(result.status).toBe("failed");
      expect(result.error).toMatch(sentence);
      expect(result.error).not.toContain("many-secret");
      expect(result.final_output).toBeUndefined();
      expect(activityMocks.publishEventActivity).toHaveBeenCalledWith(
        expect.objectContaining({
          event_type: "WorkflowExecutionFailed",
          error: result.error,
        }),
      );
      expect(activityMocks.publishEventActivity).not.toHaveBeenCalledWith(
        expect.objectContaining({ event_type: "WorkflowExecutionCompleted" }),
      );
    },
  );

  it("reads the outputs in a list as its items are declared", async () => {
    const result = await runPrinting("7", {
      output_template: { counts: ["{{COUNT.stdout}}", "8"] },
      output_schema: {
        type: "object",
        properties: { counts: { type: "array", items: { type: "integer" } } },
      },
    });

    expect(result.status).toBe("completed");
    expect(result.final_output).toEqual({ counts: [7, 8] });
  });

  // Temporal replays a run on the worker that takes it over. A run that an
  // older worker began goes on to the end that worker would have given it.
  it("gives a run that an older worker began the end it had there", async () => {
    patchModel.passedBefore.add("checked-final-output");
    try {
      const unread = await runPrinting("many", {
        output_template: { count: "{{COUNT.stdout}}" },
        output_schema: {
          type: "object",
          properties: { count: { type: "integer" } },
          required: ["count", "summary"],
        },
      });
      expect(unread.status).toBe("completed");
      expect(unread.final_output).toEqual({ count: NaN });
    } finally {
      patchModel.passedBefore.clear();
    }
  });

  it.each([
    ["object", "not json", /output "report".*object.*not JSON/],
    ["array", "", /output "report".*array.*not JSON/],
    [
      "array",
      "[".repeat(101) + "]".repeat(101),
      /output "report".*more than 100 levels/,
    ],
  ])(
    "ends the run failed when an output declared as %s cannot be read",
    async (type, stdout, sentence) => {
      activityMocks.fetchWorkflowDefinition.mockResolvedValue({
        ...baseDefinition(
          {
            REPORT: {
              kind: "ContainerRun",
              container_run_name: "report",
              container_run_image: "alpine",
              container_run_command: ["report"],
              transitions: [],
            },
          },
          "REPORT",
        ),
        output_template: { report: "{{{REPORT.output.stdout}}}" },
        output_schema: {
          type: "object",
          properties: { report: { type } },
        },
      });
      activityMocks.executeContainerRunActivity.mockResolvedValue({
        exit_code: 0,
        stdout,
        stderr: "",
        duration_ms: 10,
        attempts: 1,
      });

      const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

      expect(result.status).toBe("failed");
      expect(result.error).toMatch(sentence);
      expect(result.final_output).toBeUndefined();
      expect(activityMocks.publishEventActivity).toHaveBeenCalledWith(
        expect.objectContaining({
          event_type: "WorkflowExecutionFailed",
          error: result.error,
        }),
      );
      expect(activityMocks.publishEventActivity).not.toHaveBeenCalledWith(
        expect.objectContaining({ event_type: "WorkflowExecutionCompleted" }),
      );
    },
  );

  it("repeats the end an older worker gave a declared output of more levels", async () => {
    patchModel.passedBefore.add("declared-output-levels");
    const stdout = "[".repeat(101) + "]".repeat(101);
    activityMocks.fetchWorkflowDefinition.mockResolvedValue({
      ...baseDefinition(
        {
          REPORT: {
            kind: "ContainerRun",
            container_run_name: "report",
            container_run_image: "alpine",
            container_run_command: ["report"],
            transitions: [],
          },
        },
        "REPORT",
      ),
      output_template: { report: "{{{REPORT.output.stdout}}}" },
      output_schema: {
        type: "object",
        properties: { report: { type: "array" } },
      },
    });
    activityMocks.executeContainerRunActivity.mockResolvedValue({
      exit_code: 0,
      stdout,
      stderr: "",
      duration_ms: 10,
      attempts: 1,
    });

    try {
      const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

      expect(result.status).toBe("completed");
      expect(JSON.stringify(result.final_output?.report)).toBe(stdout);
    } finally {
      patchModel.passedBefore.clear();
    }
  });

  it("reads a declared output of 100 levels", async () => {
    activityMocks.fetchWorkflowDefinition.mockResolvedValue({
      ...baseDefinition(
        {
          REPORT: {
            kind: "ContainerRun",
            container_run_name: "report",
            container_run_image: "alpine",
            container_run_command: ["report"],
            transitions: [],
          },
        },
        "REPORT",
      ),
      output_template: { report: "{{{REPORT.output.stdout}}}" },
      output_schema: {
        type: "object",
        properties: { report: { type: "array" } },
      },
    });
    const stdout = "[".repeat(100) + "]".repeat(100);
    activityMocks.executeContainerRunActivity.mockResolvedValue({
      exit_code: 0,
      stdout,
      stderr: "",
      duration_ms: 10,
      attempts: 1,
    });

    const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

    expect(result.status).toBe("completed");
    expect(JSON.stringify(result.final_output?.report)).toBe(stdout);
  });

  // Temporal replays a run on the worker that takes it over. A run begun
  // before this end was there, on a worker that already checks an output or on
  // one that does not, goes on to the end it would have had.
  it.each([
    ["checks outputs", ["last-output-as-final"]],
    [
      "does not check outputs",
      ["checked-final-output", "last-output-as-final"],
    ],
  ])(
    "gives no final_output without a template to a run begun on a worker that %s",
    async (_, marks) => {
      for (const mark of marks) patchModel.passedBefore.add(mark);
      try {
        const result = await runPrinting("ok");

        expect(result.status).toBe("completed");
        expect(result.final_output).toBeUndefined();
      } finally {
        patchModel.passedBefore.clear();
      }
    },
  );

  it("gives an agent's own output when no output_template is defined", async () => {
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(
      baseDefinition(
        {
          WRITE: {
            kind: "Agent",
            agent: "writer",
            input: "Write.",
            transitions: [],
          },
        },
        "WRITE",
      ),
    );
    activityMocks.executeAgentActivity.mockResolvedValue({
      status: "completed",
      output: "Written.",
      execution_id: "execution-1",
    });

    const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

    expect(result.status).toBe("completed");
    expect(result.final_output).toBe("Written.");
  });

  it("gives the last state's output when no output_template is defined", async () => {
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(
      baseDefinition({
        BUILD: {
          kind: "ContainerRun",
          container_run_name: "build",
          container_run_image: "rust:1.75",
          container_run_command: ["cargo", "build"],
          transitions: [],
        },
      }),
    );
    activityMocks.executeContainerRunActivity.mockResolvedValue({
      exit_code: 0,
      stdout: "ok",
      stderr: "",
      duration_ms: 100,
      attempts: 1,
    });

    const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

    expect(result.status).toBe("completed");
    expect(result.final_output).toEqual(result.output.output);
    expect(result.final_output?.stdout).toBe("ok");
    expect(activityMocks.publishEventActivity).toHaveBeenCalledWith(
      expect.objectContaining({
        event_type: "WorkflowExecutionCompleted",
        final_output: expect.objectContaining({ stdout: "ok" }),
      }),
    );
  });

  // A template over a limit is no error the run goes on with.
  it("fails the run whose state has a template over a limit, with its sentence", async () => {
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(
      baseDefinition(
        {
          NOTE: {
            kind: "Action",
            action: "update_blackboard",
            args: { note: "{{> note}}" },
            transitions: [],
          },
        },
        "NOTE",
      ),
    );

    const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

    expect(result.status).toBe("failed");
    expect(JSON.stringify(result)).toContain("a template stands alone");
  });

  it("says in the output what an output_template over a limit is refused for", async () => {
    activityMocks.fetchWorkflowDefinition.mockResolvedValue({
      ...baseDefinition(
        {
          NOTE: {
            kind: "Action",
            action: "update_blackboard",
            args: { note: "x" },
            transitions: [],
          },
        },
        "NOTE",
      ),
      output_template: { note: "{{note}}", parts: "{{> note}}" },
    });

    const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

    expect(result.status).toBe("completed");
    expect(result.final_output?.parts).toMatch(/^\{\{ ERROR: .+stands alone \}\}$/s);
  });

  // AEGIS DEC-31 c3 (CLAUSE-474): rendering is strict, so a missing key fails
  // instead of rendering empty; the failure answers the error placeholder
  // (the workflow goes on) and logs the error with its template.
  it("renders a missing blackboard key as the error placeholder in output_template, and logs it", async () => {
    vi.mocked(workflowLog.error).mockClear();
    activityMocks.fetchWorkflowDefinition.mockResolvedValue({
      ...baseDefinition({
        BUILD: {
          kind: "ContainerRun",
          container_run_name: "build",
          container_run_image: "rust:1.75",
          container_run_command: ["cargo", "build"],
          transitions: [],
        },
      }),
      output_template: {
        present: "{{BUILD.stdout}}",
        missing: "{{NONEXISTENT.output.value}}",
      },
    });
    activityMocks.executeContainerRunActivity.mockResolvedValue({
      exit_code: 0,
      stdout: "build-ok",
      stderr: "",
      duration_ms: 100,
      attempts: 1,
    });

    const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

    expect(result.final_output?.present).toBe("build-ok");
    expect(result.status).toBe("completed");
    expect(result.final_output?.missing).toMatch(/^\{\{ ERROR: .+ \}\}$/s);
    expect(vi.mocked(workflowLog.error)).toHaveBeenCalledWith(
      "Template rendering failed",
      expect.objectContaining({ template: "{{NONEXISTENT.output.value}}" }),
    );
  });

  // AEGIS DEC-31 c2 (CLAUSE-473): a template calls only the helpers the worker
  // registers, and reaches nothing through an object's prototype. Either
  // answers the error placeholder.
  it("refuses a helper the worker does not register and a read of an object's prototype", async () => {
    activityMocks.fetchWorkflowDefinition.mockResolvedValue({
      ...baseDefinition({
        BUILD: {
          kind: "ContainerRun",
          container_run_name: "build",
          container_run_image: "rust:1.75",
          container_run_command: ["cargo", "build"],
          transitions: [],
        },
      }),
      output_template: {
        registered: "{{upper BUILD.stdout}}",
        unregistered: "{{shell BUILD.stdout}}",
        prototype: "{{constructor.constructor}}",
      },
    });
    activityMocks.executeContainerRunActivity.mockResolvedValue({
      exit_code: 0,
      stdout: "build-ok",
      stderr: "",
      duration_ms: 100,
      attempts: 1,
    });

    const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

    expect(result.status).toBe("completed");
    expect(result.final_output?.registered).toBe("BUILD-OK");
    expect(result.final_output?.unregistered).toMatch(
      /^\{\{ ERROR: .+ \}\}$/s,
    );
    expect(result.final_output?.prototype).toMatch(/^\{\{ ERROR: .+ \}\}$/s);
  });
});

describe("ContainerRunStateResult shape", () => {
  beforeEach(() => {
    for (const fn of Object.values(activityMocks)) {
      fn.mockReset();
    }
    for (const fn of Object.values(terminalActivityMocks)) {
      fn.mockReset();
    }
    executeAgentRpcMock.mockReset();
    activityMocks.publishEventActivity.mockResolvedValue(undefined);
  });

  it("ContainerRun state output matches ContainerRunStateResult with root and nested fields", async () => {
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(
      baseDefinition({
        BUILD: {
          kind: "ContainerRun",
          container_run_name: "build",
          container_run_image: "rust:1.75",
          container_run_command: ["cargo", "build"],
          transitions: [],
        },
      }),
    );
    activityMocks.executeContainerRunActivity.mockResolvedValue({
      exit_code: 0,
      stdout: "compiled",
      stderr: "warn: unused",
      duration_ms: 250,
      attempts: 2,
    });

    const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });
    const build = result.blackboard?.BUILD;

    expect(result.status).toBe("completed");
    // Root-level fields
    expect(build?.status).toBe("success");
    expect(build?.exit_code).toBe(0);
    expect(build?.stdout).toBe("compiled");
    expect(build?.stderr).toBe("warn: unused");
    expect(build?.duration_ms).toBe(250);
    expect(build?.attempts).toBe(2);
    // Nested output object mirrors root fields
    expect(build?.output).toBeDefined();
    expect(build?.output?.exit_code).toBe(0);
    expect(build?.output?.stdout).toBe("compiled");
    expect(build?.output?.stderr).toBe("warn: unused");
    expect(build?.output?.duration_ms).toBe(250);
    expect(build?.output?.attempts).toBe(2);
  });
});

describe("max_state_visits and max_total_transitions", () => {
  beforeEach(() => {
    for (const fn of Object.values(activityMocks)) {
      fn.mockReset();
    }
    for (const fn of Object.values(terminalActivityMocks)) {
      fn.mockReset();
    }
    executeAgentRpcMock.mockReset();
    activityMocks.publishEventActivity.mockResolvedValue(undefined);
  });

  it("terminates workflow when a state exceeds its explicit max_state_visits", async () => {
    // A -> B -> A loop where A has max_state_visits: 2
    // A will be visited twice; on the third visit it should terminate.
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(
      baseDefinition(
        {
          A: {
            kind: "Action",
            action: "update_blackboard",
            args: { note: "echo a" },
            max_state_visits: 2,
            transitions: [{ condition: "always", target: "B" }],
          },
          B: {
            kind: "Action",
            action: "update_blackboard",
            args: { note: "echo b" },
            transitions: [{ condition: "always", target: "A" }],
          },
        },
        "A",
      ),
    );

    const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

    expect(result.status).toBe("failed");
    expect(result.output?.error).toContain(
      'State "A" exceeded max_state_visits limit of 2',
    );
    // A visited at iteration 1, 3 (after A->B->A), then iteration 5 triggers the limit
    expect(activityMocks.publishEventActivity).toHaveBeenCalledWith(
      expect.objectContaining({
        event_type: "WorkflowStateVisitLimitExceeded",
        state_name: "A",
        max_visits: 2,
        actual_visits: 2,
      }),
    );
  });

  it("applies default max_state_visits of 5 when not explicitly set", async () => {
    // A -> B -> A loop with no explicit max_state_visits
    // Should terminate after A is visited 5 times (default)
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(
      baseDefinition(
        {
          A: {
            kind: "Action",
            action: "update_blackboard",
            args: { note: "echo a" },
            transitions: [{ condition: "always", target: "B" }],
          },
          B: {
            kind: "Action",
            action: "update_blackboard",
            args: { note: "echo b" },
            transitions: [{ condition: "always", target: "A" }],
          },
        },
        "A",
      ),
    );

    const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

    expect(result.status).toBe("failed");
    expect(result.output?.error).toContain(
      'State "A" exceeded max_state_visits limit of 5',
    );
  });

  it("terminates workflow when max_total_transitions is exceeded", async () => {
    // Linear chain A -> B -> C -> A with max_total_transitions: 3
    // Should terminate after 3 transitions total
    activityMocks.fetchWorkflowDefinition.mockResolvedValue({
      ...baseDefinition(
        {
          A: {
            kind: "Action",
            action: "update_blackboard",
            args: { note: "echo a" },
            max_state_visits: 20,
            transitions: [{ condition: "always", target: "B" }],
          },
          B: {
            kind: "Action",
            action: "update_blackboard",
            args: { note: "echo b" },
            max_state_visits: 20,
            transitions: [{ condition: "always", target: "C" }],
          },
          C: {
            kind: "Action",
            action: "update_blackboard",
            args: { note: "echo c" },
            max_state_visits: 20,
            transitions: [{ condition: "always", target: "A" }],
          },
        },
        "A",
      ),
      max_total_transitions: 3,
    });

    const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

    expect(result.status).toBe("failed");
    expect(result.error).toBe("Max iterations exceeded");
    expect(result.iterations).toBe(3);
  });

  function emittedEventTypes(): string[] {
    return activityMocks.publishEventActivity.mock.calls.map(
      (call) => call[0].event_type,
    );
  }

  function failedEvents(): any[] {
    return activityMocks.publishEventActivity.mock.calls
      .map((call) => call[0])
      .filter((event) => event.event_type === "WorkflowExecutionFailed");
  }

  it("ends a run that exceeds max_state_visits with exactly one WorkflowExecutionFailed, after the visit-limit event and the workspace's destruction", async () => {
    // Production, 2026-10-01: execution 6054290c reached its third visit to
    // EXECUTION_FAILED (max 2); the worker emitted only
    // WorkflowStateVisitLimitExceeded, so the orchestrator's record stayed
    // running.
    activityMocks.fetchWorkflowDefinition.mockResolvedValue({
      ...baseDefinition(
        {
          A: {
            kind: "Action",
            action: "update_blackboard",
            args: { note: "echo a" },
            max_state_visits: 2,
            transitions: [{ condition: "always", target: "B" }],
          },
          B: {
            kind: "Action",
            action: "update_blackboard",
            args: { note: "echo b" },
            transitions: [{ condition: "always", target: "A" }],
          },
        },
        "A",
      ),
      spec_storage: { workspace: { storage_class: "ephemeral" } },
    });
    activityMocks.createEphemeralWorkspaceActivity.mockResolvedValue({
      volume_id: "vol-1",
      remote_path: "/remote/vol-1",
    });
    activityMocks.destroyWorkspaceVolumeActivity.mockResolvedValue(undefined);

    const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

    expect(result.status).toBe("failed");
    const types = emittedEventTypes();
    const limitIndex = types.indexOf("WorkflowStateVisitLimitExceeded");
    const failedIndex = types.indexOf("WorkflowExecutionFailed");
    expect(limitIndex).toBeGreaterThanOrEqual(0);
    expect(failedIndex).toBeGreaterThan(limitIndex);
    expect(failedIndex).toBe(types.length - 1);

    const failed = failedEvents();
    expect(failed).toHaveLength(1);
    expect(failed[0].error).toBe(
      'State "A" exceeded max_state_visits limit of 2',
    );
    expect(failed[0].error).toBe(result.output?.error);

    expect(activityMocks.destroyWorkspaceVolumeActivity).toHaveBeenCalledTimes(
      1,
    );
    const destroyOrder =
      activityMocks.destroyWorkspaceVolumeActivity.mock.invocationCallOrder[0];
    const publishOrders =
      activityMocks.publishEventActivity.mock.invocationCallOrder;
    expect(destroyOrder).toBeGreaterThan(publishOrders[limitIndex]);
    expect(publishOrders[failedIndex]).toBeGreaterThan(destroyOrder);
  });

  it("still emits WorkflowExecutionFailed on a visit-limit run whose workspace destruction fails", async () => {
    activityMocks.fetchWorkflowDefinition.mockResolvedValue({
      ...baseDefinition(
        {
          A: {
            kind: "Action",
            action: "update_blackboard",
            args: { note: "echo a" },
            max_state_visits: 1,
            transitions: [{ condition: "always", target: "A" }],
          },
        },
        "A",
      ),
      spec_storage: { workspace: { storage_class: "ephemeral" } },
    });
    activityMocks.createEphemeralWorkspaceActivity.mockResolvedValue({
      volume_id: "vol-1",
    });
    activityMocks.destroyWorkspaceVolumeActivity.mockRejectedValue(
      new Error("storage unavailable"),
    );

    const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

    expect(result.status).toBe("failed");
    const failed = failedEvents();
    expect(failed).toHaveLength(1);
    expect(failed[0].error).toBe(
      'State "A" exceeded max_state_visits limit of 1',
    );
  });

  it("emits exactly one WorkflowExecutionFailed when max_total_transitions is exceeded", async () => {
    activityMocks.fetchWorkflowDefinition.mockResolvedValue({
      ...baseDefinition(
        {
          A: {
            kind: "Action",
            action: "update_blackboard",
            args: { note: "echo a" },
            max_state_visits: 20,
            transitions: [{ condition: "always", target: "A" }],
          },
        },
        "A",
      ),
      max_total_transitions: 3,
    });

    const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

    expect(result.status).toBe("failed");
    const failed = failedEvents();
    expect(failed).toHaveLength(1);
    expect(failed[0].error).toBe("Max iterations exceeded");
    expect(emittedEventTypes()).not.toContain(
      "WorkflowStateVisitLimitExceeded",
    );
  });

  it("emits exactly one WorkflowExecutionFailed when a state's activity fails", async () => {
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(
      baseDefinition(
        {
          A: {
            kind: "ContainerRun",
            container_run_name: "build",
            container_run_image: "rust:1.75",
            container_run_command: ["cargo", "build"],
            transitions: [],
          },
        },
        "A",
      ),
    );
    activityMocks.executeContainerRunActivity.mockRejectedValue(
      new Error("command crashed"),
    );

    const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

    expect(result.status).toBe("failed");
    const failed = failedEvents();
    expect(failed).toHaveLength(1);
    expect(failed[0].error).toBe("command crashed");
  });

  it("ends a run with the orchestrator's sentence when it refuses a container step", async () => {
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(
      baseDefinition(
        {
          A: {
            kind: "ContainerRun",
            container_run_name: "migrate",
            container_run_image: "postgres:16",
            container_run_command: ["psql"],
            transitions: [],
          },
        },
        "A",
      ),
    );
    // The shape Temporal gives the workflow: an ActivityFailure whose cause
    // is the activity's own ApplicationFailure, with the refusal's sentence.
    const refusal =
      "egress rule db.example.com:5432 is outside security context zaru-free's network ceiling: no rule of its max_egress admits it";
    activityMocks.executeContainerRunActivity.mockRejectedValue(
      new Error("Activity task failed", { cause: new Error(refusal) }),
    );

    const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

    expect(result.status).toBe("failed");
    expect(result.error).toBe(refusal);
    const failed = failedEvents();
    expect(failed).toHaveLength(1);
    expect(failed[0].error).toBe(refusal);
  });
});

describe("ADR-113 attachment hydration", () => {
  beforeEach(() => {
    for (const fn of Object.values(activityMocks)) {
      fn.mockReset();
    }
    for (const fn of Object.values(terminalActivityMocks)) {
      fn.mockReset();
    }
    executeAgentRpcMock.mockReset();
    activityMocks.publishEventActivity.mockResolvedValue(undefined);
  });

  const sampleAttachments = [
    {
      volume_id: "chat-attachments",
      path: "uploads/2026-04/abc.pdf",
      name: "abc.pdf",
      mime_type: "application/pdf",
      size: 12345,
      sha256: "deadbeef",
    },
  ];

  it("threads attachments onto Agent state's executeAgentActivity call", async () => {
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(
      baseDefinition(
        {
          ANALYZE: {
            kind: "Agent",
            agent: "doc-analyzer",
            input: "Analyze the attached docs",
            transitions: [],
          },
        },
        "ANALYZE",
      ),
    );
    activityMocks.executeAgentActivity.mockResolvedValue({
      status: "completed",
      output: "ok",
      iterations: 1,
    });

    await aegis_workflow({
      workflow_id: "wf-1",
      input: {},
      attachments: sampleAttachments,
    });

    expect(activityMocks.executeAgentActivity).toHaveBeenCalledWith(
      expect.objectContaining({
        attachments: sampleAttachments,
      }),
    );
  });

  it("merges attachments into INTENT_INPUTS env for ContainerRun states", async () => {
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(
      baseDefinition(
        {
          EXECUTE: {
            kind: "ContainerRun",
            container_run_name: "run",
            container_run_image: "python:3.12-slim",
            container_run_command: ["python3", "/workspace/solution.py"],
            transitions: [],
          },
        },
        "EXECUTE",
      ),
    );
    activityMocks.executeContainerRunActivity.mockResolvedValue({
      exit_code: 0,
      stdout: "ok",
      stderr: "",
      duration_ms: 50,
      attempts: 1,
    });

    await aegis_workflow({
      workflow_id: "wf-1",
      input: { language: "python" },
      attachments: sampleAttachments,
    });

    const call = activityMocks.executeContainerRunActivity.mock.calls[0][0];
    const intentInputs = JSON.parse(call.env.INTENT_INPUTS);
    expect(intentInputs.attachments).toEqual(sampleAttachments);
    expect(intentInputs.language).toBe("python");
  });

  it("renders {{attachments}} in Handlebars context for Agent input templates", async () => {
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(
      baseDefinition(
        {
          ANALYZE: {
            kind: "Agent",
            agent: "doc-analyzer",
            input: "Files: {{{json attachments}}}",
            transitions: [],
          },
        },
        "ANALYZE",
      ),
    );
    activityMocks.executeAgentActivity.mockResolvedValue({
      status: "completed",
      output: "ok",
      iterations: 1,
    });

    await aegis_workflow({
      workflow_id: "wf-1",
      input: {},
      attachments: sampleAttachments,
    });

    const call = activityMocks.executeAgentActivity.mock.calls[0][0];
    expect(call.input).toBe(`Files: ${JSON.stringify(sampleAttachments)}`);
  });

  it("omits attachments from gRPC request when dispatch carries none", async () => {
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(
      baseDefinition(
        {
          ANALYZE: {
            kind: "Agent",
            agent: "123e4567-e89b-12d3-a456-426614174000",
            input: "no attachments here",
            transitions: [],
          },
        },
        "ANALYZE",
      ),
    );
    const actualActivities = await vi.importActual<
      typeof import("../activities/index.js")
    >("../activities/index.js");
    activityMocks.executeAgentActivity.mockImplementation(
      actualActivities.executeAgentActivity,
    );
    executeAgentRpcMock.mockResolvedValue([
      {
        event_type: "ExecutionCompleted",
        execution_id: "child-exec-1",
        timestamp: "2026-03-22T08:32:12.572760Z",
        final_output: "ok",
        total_iterations: 1,
      },
    ]);

    await aegis_workflow({ workflow_id: "wf-1", input: {} });

    const request = executeAgentRpcMock.mock.calls[0][0];
    expect(request.attachments).toBeUndefined();
  });
});

describe("score transitions read the score a state carries", () => {
  beforeEach(() => {
    for (const fn of Object.values(activityMocks)) {
      fn.mockReset();
    }
    for (const fn of Object.values(terminalActivityMocks)) {
      fn.mockReset();
    }
    executeAgentRpcMock.mockReset();
    activityMocks.publishEventActivity.mockResolvedValue(undefined);
  });

  const terminals = {
    DONE: {
      kind: "Action" as const,
      action: "update_blackboard",
      args: { note: "echo done" },
      transitions: [],
    },
    FAILED: {
      kind: "Action" as const,
      action: "update_blackboard",
      args: { note: "echo failed" },
      transitions: [],
    },
    OTHER: {
      kind: "Action" as const,
      action: "update_blackboard",
      args: { note: "echo other" },
      transitions: [],
    },
  };

  const scoreRoutes = [
    { condition: "score_above" as const, threshold: 0.7, target: "DONE" },
    { condition: "score_below" as const, threshold: 0.7, target: "FAILED" },
  ];

  function panelDefinition() {
    return baseDefinition(
      {
        PANEL: {
          kind: "ParallelAgents",
          agents: [
            { agent: "judge-a", input: "{}", weight: 1.0 },
            { agent: "judge-b", input: "{}", weight: 1.0 },
          ],
          consensus: { strategy: "weighted_average", threshold: 0.8 },
          transitions: scoreRoutes,
        },
        ...terminals,
      },
      "PANEL",
    );
  }

  function failedEvents() {
    return activityMocks.publishEventActivity.mock.calls
      .map((call) => call[0])
      .filter((e) => e.event_type === "WorkflowExecutionFailed");
  }

  it("routes a ParallelAgents state whose consensus score is 0.94 by score_above to DONE", async () => {
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(panelDefinition());
    activityMocks.executeParallelAgentsActivity.mockResolvedValue({
      consensus: {
        score: 0.94,
        confidence: 0.97,
        strategy: "weighted_average",
      },
    });

    const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

    expect(result.status).toBe("completed");
    expect(result.final_state).toBe("DONE");
  });

  it("runs a ParallelAgents panel as part of its workflow execution", async () => {
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(panelDefinition());
    activityMocks.executeParallelAgentsActivity.mockResolvedValue({
      consensus: {
        score: 0.94,
        confidence: 0.97,
        strategy: "weighted_average",
      },
    });

    await aegis_workflow({ workflow_id: "wf-1", input: {} });

    expect(
      activityMocks.executeParallelAgentsActivity.mock.calls[0][0]
        .workflowExecutionId,
    ).toBe("exec-123");
  });

  it("routes a ParallelAgents state whose consensus score is 0.5 by score_below to FAILED", async () => {
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(panelDefinition());
    activityMocks.executeParallelAgentsActivity.mockResolvedValue({
      consensus: { score: 0.5, confidence: 0.9, strategy: "weighted_average" },
    });

    const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

    expect(result.final_state).toBe("FAILED");
  });

  it.each([
    ["score", { score: 0.9 }, "DONE"],
    ["score", { score: 0.3 }, "FAILED"],
    ["final_score", { final_score: 0.9 }, "DONE"],
    ["final_score", { final_score: 0.3 }, "FAILED"],
  ])(
    "routes an Agent state whose output carries %s %j to %s",
    async (_field, extra, expected) => {
      activityMocks.fetchWorkflowDefinition.mockResolvedValue(
        baseDefinition(
          {
            CHECK: {
              kind: "Agent",
              agent: "checker",
              input: "check",
              transitions: scoreRoutes,
            },
            ...terminals,
          },
          "CHECK",
        ),
      );
      activityMocks.executeAgentActivity.mockResolvedValue({
        status: "completed",
        output: "checked",
        iterations: 1,
        ...extra,
      });

      const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

      expect(result.final_state).toBe(expected);
    },
  );

  it("fails the run, naming the state, when a state with only score transitions carries no score (skill-import's PARSE_AND_VALIDATE)", async () => {
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(
      baseDefinition(
        {
          PARSE_AND_VALIDATE: {
            kind: "Agent",
            agent: "skill-validator",
            input: "validate",
            transitions: scoreRoutes,
          },
          ...terminals,
        },
        "PARSE_AND_VALIDATE",
      ),
    );
    activityMocks.executeAgentActivity.mockResolvedValue({
      status: "completed",
      output: { quality_score: 0.9 },
      iterations: 1,
      execution_id: "exec-child",
    });

    const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

    const expectedError =
      'State "PARSE_AND_VALIDATE" carries no score for its score transitions';
    expect(result.status).toBe("failed");
    expect(result.error).toBe(expectedError);
    expect(result.final_state).toBe("PARSE_AND_VALIDATE");
    const failed = failedEvents();
    expect(failed).toHaveLength(1);
    expect(failed[0].error).toBe(expectedError);
  });

  describe("an Agent state carries its agent's score", () => {
    function agentDefinition() {
      return baseDefinition(
        {
          PARSE_AND_VALIDATE: {
            kind: "Agent",
            agent: "123e4567-e89b-12d3-a456-426614174000",
            input: "validate",
            transitions: [
              { condition: "score_above", threshold: 0.7, target: "NEXT" },
              { condition: "score_below", threshold: 0.7, target: "FAILED" },
            ],
          },
          NEXT: {
            kind: "Action",
            action: "update_blackboard",
            args: { note: "echo next" },
            transitions: [],
          },
          ...terminals,
        },
        "PARSE_AND_VALIDATE",
      );
    }

    async function runWithFinalOutput(finalOutput: string) {
      const actualActivities = await vi.importActual<
        typeof import("../activities/index.js")
      >("../activities/index.js");
      activityMocks.fetchWorkflowDefinition.mockResolvedValue(
        agentDefinition(),
      );
      activityMocks.executeAgentActivity.mockImplementation(
        actualActivities.executeAgentActivity,
      );
      executeAgentRpcMock.mockResolvedValue([
        {
          event_type: "ExecutionCompleted",
          execution_id: "child-exec-1",
          timestamp: "2026-10-02T06:30:00Z",
          final_output: finalOutput,
          total_iterations: 1,
        },
      ]);
      return aegis_workflow({ workflow_id: "wf-1", input: {} });
    }

    it("routes by score_above to NEXT when the agent returns a JSON object with score 0.9", async () => {
      const result = await runWithFinalOutput(
        JSON.stringify({ score: 0.9, summary: "valid skill" }),
      );

      expect(result.error).toBeUndefined();
      expect(result.status).toBe("completed");
      expect(result.final_state).toBe("NEXT");
      expect(result.blackboard?.PARSE_AND_VALIDATE?.score).toBe(0.9);
      expect(result.blackboard?.PARSE_AND_VALIDATE?.output?.summary).toBe(
        "valid skill",
      );
    });

    it("routes by score_below to FAILED when the agent returns a JSON object with score 0.3", async () => {
      const result = await runWithFinalOutput(
        "```json\n" + JSON.stringify({ score: 0.3 }) + "\n```",
      );

      expect(result.error).toBeUndefined();
      expect(result.status).toBe("completed");
      expect(result.final_state).toBe("FAILED");
      expect(result.blackboard?.PARSE_AND_VALIDATE?.score).toBe(0.3);
    });

    it.each([
      ["text", "The skill looks valid, score 0.9"],
      ["an object without a score", JSON.stringify({ quality_score: 0.9 })],
      ["a score that is not a number", JSON.stringify({ score: "0.9" })],
      ["a score above 1.0", JSON.stringify({ score: 1.5 })],
      ["a score below 0.0", JSON.stringify({ score: -0.1 })],
      ["an array", JSON.stringify([{ score: 0.9 }])],
    ])(
      "carries no score when the agent returns %s, and the run fails naming the state",
      async (_kind, finalOutput) => {
        const result = await runWithFinalOutput(finalOutput);

        expect(result.status).toBe("failed");
        expect(result.error).toBe(
          'State "PARSE_AND_VALIDATE" carries no score for its score transitions',
        );
        expect(result.final_state).toBe("PARSE_AND_VALIDATE");
      },
    );
  });

  it("takes another matching transition when a state carries no score", async () => {
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(
      baseDefinition(
        {
          CHECK: {
            kind: "Agent",
            agent: "checker",
            input: "check",
            transitions: [
              ...scoreRoutes,
              { condition: "on_success", target: "OTHER" },
            ],
          },
          ...terminals,
        },
        "CHECK",
      ),
    );
    activityMocks.executeAgentActivity.mockResolvedValue({
      status: "completed",
      output: "checked",
      iterations: 1,
    });

    const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

    expect(result.status).toBe("completed");
    expect(result.final_state).toBe("OTHER");
  });

  describe("score_between, score_and_confidence_above and consensus read a missing score as absent", () => {
    function agentState(
      transitions: TemporalWorkflowDefinition["states"][string]["transitions"],
      output: Record<string, unknown>,
    ) {
      activityMocks.fetchWorkflowDefinition.mockResolvedValue(
        baseDefinition(
          {
            CHECK: {
              kind: "Agent",
              agent: "checker",
              input: "check",
              transitions,
            },
            ...terminals,
          },
          "CHECK",
        ),
      );
      activityMocks.executeAgentActivity.mockResolvedValue({
        status: "completed",
        output: "checked",
        iterations: 1,
        ...output,
      });
    }

    function panelState(
      transitions: TemporalWorkflowDefinition["states"][string]["transitions"],
      consensus: Record<string, unknown>,
    ) {
      activityMocks.fetchWorkflowDefinition.mockResolvedValue(
        baseDefinition(
          {
            PANEL: {
              kind: "ParallelAgents",
              agents: [
                { agent: "judge-a", input: "{}", weight: 1.0 },
                { agent: "judge-b", input: "{}", weight: 1.0 },
              ],
              consensus: { strategy: "weighted_average", threshold: 0.8 },
              transitions,
            },
            ...terminals,
          },
          "PANEL",
        ),
      );
      activityMocks.executeParallelAgentsActivity.mockResolvedValue({
        consensus,
      });
    }

    const noScoreError = (state: string) =>
      `State "${state}" carries no score for its score transitions`;

    it("score_between does not match a state that carries no score", async () => {
      agentState(
        [
          { condition: "score_between", min: 0, max: 0.5, target: "FAILED" },
          { condition: "on_success", target: "OTHER" },
        ],
        {},
      );

      const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

      expect(result.error).toBeUndefined();
      expect(result.final_state).toBe("OTHER");
    });

    it.each([
      [0.3, "FAILED"],
      [0.9, "OTHER"],
    ])(
      "score_between reads a score of %s as today",
      async (score, expected) => {
        agentState(
          [
            { condition: "score_between", min: 0, max: 0.5, target: "FAILED" },
            { condition: "on_success", target: "OTHER" },
          ],
          { score },
        );

        const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

        expect(result.final_state).toBe(expected);
      },
    );

    it.each([
      ["no score", { confidence: 0.9 }],
      ["no confidence", { score: 0.9 }],
      ["neither", {}],
    ])(
      "score_and_confidence_above does not match a state with %s",
      async (_kind, output) => {
        agentState(
          [
            {
              condition: "score_and_confidence_above",
              threshold: 0,
              target: "DONE",
            },
            { condition: "on_success", target: "OTHER" },
          ],
          output,
        );

        const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

        expect(result.error).toBeUndefined();
        expect(result.final_state).toBe("OTHER");
      },
    );

    it.each([
      [{ score: 0.9, confidence: 0.9 }, "DONE"],
      [{ score: 0.6, confidence: 0.9 }, "OTHER"],
      [{ score: 0.9, confidence: 0.6 }, "OTHER"],
      [{ final_score: 0.9, confidence: 0.9 }, "DONE"],
    ])(
      "score_and_confidence_above reads %j as today",
      async (output, expected) => {
        agentState(
          [
            {
              condition: "score_and_confidence_above",
              threshold: 0.7,
              target: "DONE",
            },
            { condition: "on_success", target: "OTHER" },
          ],
          output,
        );

        const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

        expect(result.final_state).toBe(expected);
      },
    );

    it("the consensus condition does not match a ParallelAgents state whose consensus has no score", async () => {
      panelState(
        [
          { condition: "consensus", target: "DONE" },
          { condition: "always", target: "OTHER" },
        ],
        {
          strategy: "weighted_average",
          metadata: { reasoning: "there is no score to combine" },
        },
      );

      const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

      expect(result.error).toBeUndefined();
      expect(result.final_state).toBe("OTHER");
    });

    it.each([
      [{ score: 0.9, confidence: 0.8 }, "DONE"],
      [{ score: 0.6, confidence: 0.8 }, "OTHER"],
      [{ score: 0.9, confidence: 0.5 }, "OTHER"],
    ])(
      "the consensus condition reads a consensus of %j as today",
      async (consensus, expected) => {
        panelState(
          [
            {
              condition: "consensus",
              threshold: 0.8,
              agreement: 0.7,
              target: "DONE",
            },
            { condition: "always", target: "OTHER" },
          ],
          { ...consensus, strategy: "weighted_average" },
        );

        const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

        expect(result.final_state).toBe(expected);
      },
    );

    it("score_between and score_and_confidence_above read a ParallelAgents state's consensus score and confidence", async () => {
      panelState(
        [
          { condition: "score_between", min: 0, max: 0.5, target: "FAILED" },
          {
            condition: "score_and_confidence_above",
            threshold: 0.7,
            target: "DONE",
          },
          { condition: "always", target: "OTHER" },
        ],
        { score: 0.9, confidence: 0.8, strategy: "weighted_average" },
      );

      const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

      expect(result.final_state).toBe("DONE");
    });

    it("fails the run, naming the state, when it declares only score_between and carries no score", async () => {
      agentState(
        [{ condition: "score_between", min: 0, max: 0.5, target: "FAILED" }],
        {},
      );

      const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

      expect(result.error).toBe(noScoreError("CHECK"));
      expect(result.status).toBe("failed");
    });

    it("fails the run, naming the state, when it declares only score_and_confidence_above and carries no score", async () => {
      agentState(
        [
          {
            condition: "score_and_confidence_above",
            threshold: 0.7,
            target: "DONE",
          },
        ],
        { confidence: 0.9 },
      );

      const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

      expect(result.error).toBe(noScoreError("CHECK"));
      expect(result.status).toBe("failed");
    });

    it("fails the run, naming the state, when it declares only the consensus condition and its consensus has no score", async () => {
      panelState([{ condition: "consensus", target: "DONE" }], {
        strategy: "weighted_average",
      });

      const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

      expect(result.error).toBe(noScoreError("PANEL"));
      expect(result.status).toBe("failed");
    });
  });
});

describe("an Agent state's activity limit follows its agent's run limit", () => {
  beforeEach(() => {
    for (const fn of Object.values(activityMocks)) {
      fn.mockReset();
    }
    for (const fn of Object.values(terminalActivityMocks)) {
      fn.mockReset();
    }
    vi.mocked(proxyActivities).mockClear();
    agentRunLimitSecondsMock.mockClear();
    activityMocks.publishEventActivity.mockResolvedValue(undefined);
    const completed = { status: "completed", output: "done", iterations: 1 };
    activityMocks.executeAgentActivity.mockResolvedValue(completed);
    terminalActivityMocks.executeAgentActivity.mockResolvedValue(completed);
  });

  function agentState(agent: string, stateName = "RECORD") {
    activityMocks.fetchWorkflowDefinition.mockResolvedValue({
      ...baseDefinition(
        { [stateName]: { kind: "Agent", agent, input: "go", transitions: [] } },
        stateName,
      ),
      tenant_id: "tenant-a",
    });
  }

  it.each([
    [1200, "1260 seconds"],
    [1800, "1860 seconds"],
  ])(
    "gives an agent whose run limit is %d s an activity of %s, a heartbeat timeout, and 3 attempts",
    async (limit, startToClose) => {
      agentState("email-loop-clerk");
      agentRunLimitSecondsMock.mockResolvedValueOnce(limit);

      const result = await aegis_workflow({
        workflow_id: "wf-1",
        input: {},
        blackboard: { tenant_id: "tenant-a" },
      });

      expect(result.status).toBe("completed");
      expect(agentRunLimitSecondsMock).toHaveBeenCalledWith({
        agentId: "email-loop-clerk",
        tenantId: "tenant-a",
      });
      expect(proxyActivities).toHaveBeenCalledWith({
        startToCloseTimeout: startToClose,
        heartbeatTimeout: "2 minutes",
        retry: { maximumAttempts: 3 },
      });
      expect(activityMocks.executeAgentActivity).toHaveBeenCalledTimes(1);
    },
  );

  it("gives the terminal validation agent the same limit with one attempt", async () => {
    agentState("workflow-creator-validator-agent", "VALIDATE");
    agentRunLimitSecondsMock.mockResolvedValueOnce(600);

    await aegis_workflow({ workflow_id: "wf-1", input: {} });

    expect(proxyActivities).toHaveBeenCalledWith({
      startToCloseTimeout: "660 seconds",
      heartbeatTimeout: "2 minutes",
      retry: { maximumAttempts: 1 },
    });
    expect(terminalActivityMocks.executeAgentActivity).toHaveBeenCalledTimes(1);
  });
});

// carbon-deploy's WAIT (AEGIS ADR-149): the orchestrator waits up to the
// wait's timeout_seconds for the deploy run, longer than the ten minutes of
// the other repository actions, so the WAIT call's activity is given that
// timeout plus a margin.
describe("an archive_deploy_wait state's activity limit follows the wait's timeout", () => {
  beforeEach(() => {
    for (const fn of Object.values(activityMocks)) {
      fn.mockReset();
    }
    vi.mocked(proxyActivities).mockClear();
    activityMocks.publishEventActivity.mockResolvedValue(undefined);
    activityMocks.runRepositoryActionActivity.mockResolvedValue({
      commit_sha: "39100000001",
      branch: "success",
      ref: "https://github.com/acme/site/actions/runs/39100000001",
    });
  });

  it.each([
    [
      "a JSON message of timeout_seconds 2400",
      "2520 seconds",
      { message: '{"cut": "forge-pilot", "timeout_seconds": 2400}' },
    ],
    ["a bare cut name", "1920 seconds", { cut: "forge-pilot" }],
  ])(
    "gives a WAIT state with %s an activity of %s",
    async (_form, startToClose, args) => {
      activityMocks.fetchWorkflowDefinition.mockResolvedValue(
        baseDefinition(
          {
            WAIT: {
              kind: "Action",
              action: "archive_deploy_wait",
              args,
              transitions: [],
            },
          },
          "WAIT",
        ),
      );

      const result = await aegis_workflow({
        workflow_id: "wf-1",
        input: {},
        tenant_id: "tenant-a",
      });

      expect(result.status).toBe("completed");
      expect(proxyActivities).toHaveBeenCalledWith({
        startToCloseTimeout: startToClose,
        retry: { maximumAttempts: 3 },
      });
      expect(activityMocks.runRepositoryActionActivity).toHaveBeenCalledTimes(
        1,
      );
    },
  );
});

// The Forge's AUDIT: a panel of judges whose own run limits exceed ten minutes
// must not be cut off at ten minutes and re-run as a fresh panel.
describe("a ParallelAgents state's activity limit follows its agents' run limits", () => {
  beforeEach(() => {
    for (const fn of Object.values(activityMocks)) {
      fn.mockReset();
    }
    vi.mocked(proxyActivities).mockClear();
    agentRunLimitSecondsMock.mockClear();
    activityMocks.publishEventActivity.mockResolvedValue(undefined);
    activityMocks.executeParallelAgentsActivity.mockResolvedValue({
      consensus: {
        score: 0.99,
        confidence: 0.95,
        strategy: "weighted_average",
      },
    });
    activityMocks.fetchWorkflowDefinition.mockResolvedValue({
      ...baseDefinition(
        {
          AUDIT: {
            kind: "ParallelAgents",
            agents: [
              { agent: "code-reviewer-agent", input: "{}", weight: 1.0 },
              { agent: "security-auditor-agent", input: "{}", weight: 2.0 },
            ],
            consensus: { strategy: "weighted_average", threshold: 0.95 },
            transitions: [
              { condition: "score_above", threshold: 0.95, target: "DONE" },
            ],
          },
          DONE: {
            kind: "Action",
            action: "update_blackboard",
            args: { note: "echo done" },
            transitions: [],
          },
        },
        "AUDIT",
      ),
      tenant_id: "tenant-a",
    });
    agentRunLimitSecondsMock
      .mockResolvedValueOnce(900)
      .mockResolvedValueOnce(600);
  });

  /** The options of every activity proxy the run itself built. */
  function proxiesBuiltByTheRun() {
    return vi.mocked(proxyActivities).mock.calls.map((call) => call[0]);
  }

  it("gives a panel whose longest agent limit is 900 s an activity of 960 seconds with a heartbeat timeout, and each agent its own limit", async () => {
    const result = await aegis_workflow({
      workflow_id: "wf-1",
      input: {},
      blackboard: { tenant_id: "tenant-a" },
    });

    expect(result.status).toBe("completed");
    expect(proxiesBuiltByTheRun()).toEqual([
      expect.objectContaining({
        startToCloseTimeout: "960 seconds",
        heartbeatTimeout: "2 minutes",
      }),
    ]);
    expect(agentRunLimitSecondsMock).toHaveBeenCalledWith({
      agentId: "code-reviewer-agent",
      tenantId: "tenant-a",
    });
    expect(agentRunLimitSecondsMock).toHaveBeenCalledWith({
      agentId: "security-auditor-agent",
      tenantId: "tenant-a",
    });
    expect(
      activityMocks.executeParallelAgentsActivity.mock.calls[0][0].agents,
    ).toEqual([
      expect.objectContaining({
        agent: "code-reviewer-agent",
        timeoutSeconds: 900,
      }),
      expect.objectContaining({
        agent: "security-auditor-agent",
        timeoutSeconds: 600,
      }),
    ]);
  });

  it("does not retry the panel's activity, so a timed-out panel is never run again as a fresh one", async () => {
    await aegis_workflow({
      workflow_id: "wf-1",
      input: {},
      blackboard: { tenant_id: "tenant-a" },
    });

    expect(proxiesBuiltByTheRun()).toEqual([
      expect.objectContaining({ retry: { maximumAttempts: 1 } }),
    ]);
    expect(activityMocks.executeParallelAgentsActivity).toHaveBeenCalledTimes(
      1,
    );
  });
});

// The Forge's EXECUTE_TESTS: a ContainerRun step's `repository` volume and its
// network policy reach the orchestrator as the definition names them; the
// orchestrator mounts the run's repository and places the step on its run's
// network (AEGIS ADR-169).
describe("a ContainerRun step's repository volume and network policy", () => {
  beforeEach(() => {
    for (const fn of Object.values(activityMocks)) {
      fn.mockReset();
    }
    activityMocks.publishEventActivity.mockResolvedValue(undefined);
    activityMocks.executeContainerRunActivity.mockResolvedValue({
      exit_code: 0,
      stdout: "ok",
      stderr: "",
      duration_ms: 10,
      attempts: 1,
    });
  });

  it("passes `repository`, `repository:<label>` and the network policy through unchanged", async () => {
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(
      baseDefinition(
        {
          EXECUTE_TESTS: {
            kind: "ContainerRun",
            container_run_image: "python:3.11-slim",
            container_run_command: ["pytest"],
            container_run_shell: true,
            container_run_volumes: [
              {
                name: "repository",
                mount_path: "/workspace",
                read_only: false,
              },
              {
                name: "repository:docs",
                mount_path: "/docs",
                read_only: true,
              },
            ],
            container_run_network: {
              egress: [{ preset: "pypi", ports: [], paths: [] }],
              peers: [],
            },
            transitions: [],
          },
        },
        "EXECUTE_TESTS",
      ),
    );

    await aegis_workflow({
      workflow_id: "wf-1",
      input: {},
      // A blackboard key of a volume-id's shape never renames the run's repository.
      blackboard: { repository_volume_id: "vol-other" },
    });

    const call = activityMocks.executeContainerRunActivity.mock.calls[0][0];
    expect(call.volumes).toEqual([
      { name: "repository", mount_path: "/workspace", read_only: false },
      { name: "repository:docs", mount_path: "/docs", read_only: true },
    ]);
    expect(call.network).toEqual({
      egress: [{ preset: "pypi", ports: [], paths: [] }],
      peers: [],
    });
  });

  // EXECUTE_TESTS of run ec3f9b6b: with no tenant on the request, core read
  // the run in the worker's own tenant, found none, and refused the step.
  it("names the run's tenant on the ContainerRun request", async () => {
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(
      baseDefinition(
        {
          EXECUTE_TESTS: {
            kind: "ContainerRun",
            container_run_image: "alpine:3.20",
            container_run_command: ["sh", "-c", "true"],
            container_run_volumes: [
              {
                name: "repository",
                mount_path: "/workspace/repository",
                read_only: false,
              },
            ],
            transitions: [],
          },
        },
        "EXECUTE_TESTS",
      ),
    );

    await aegis_workflow({
      workflow_id: "wf-1",
      input: {},
      tenant_id: "u-test",
    });

    const call = activityMocks.executeContainerRunActivity.mock.calls[0][0];
    expect(call.tenant_id).toBe("u-test");
  });

  // AEGIS ADR-100 D5: a nested workflow acts for its parent's tenant, so an
  // agent of the person's own is found there too.
  it("runs a nested workflow, and the agent it names, in the parent run's tenant", async () => {
    activityMocks.fetchWorkflowDefinition.mockImplementation(
      async (id: string) =>
        id === "wf-1"
          ? baseDefinition(
              {
                NEST: {
                  kind: "Subworkflow",
                  subworkflow_id: "wf-child",
                  transitions: [],
                },
              },
              "NEST",
            )
          : baseDefinition(
              {
                WRITE: {
                  kind: "Agent",
                  agent: "my-writer",
                  input: "go",
                  transitions: [],
                },
              },
              "WRITE",
            ),
    );
    const completed = { status: "completed", output: "done", iterations: 1 };
    activityMocks.executeAgentActivity.mockResolvedValue(completed);
    terminalActivityMocks.executeAgentActivity.mockResolvedValue(completed);
    agentRunLimitSecondsMock.mockClear();
    groupMocks.executeChild.mockReset();
    groupMocks.executeChild.mockImplementation(
      async (_type: string, options: any) => aegis_workflow(options.args[0]),
    );

    const result = await aegis_workflow({
      workflow_id: "wf-1",
      input: {},
      tenant_id: "u-test",
    });

    expect(result.error).toBeUndefined();
    expect(result.status).toBe("completed");
    expect(activityMocks.fetchWorkflowDefinition.mock.calls).toEqual([
      ["wf-1", "u-test"],
      ["wf-child", "u-test"],
    ]);
    const mine = { agentId: "my-writer", tenantId: "u-test" };
    expect(agentRunLimitSecondsMock.mock.calls).toEqual([[mine]]);
    const started = [
      ...activityMocks.executeAgentActivity.mock.calls,
      ...terminalActivityMocks.executeAgentActivity.mock.calls,
    ];
    expect(started).toEqual([[expect.objectContaining(mine)]]);
  });

  // gate015's run 8915d900: a judge of the person's own workspace is found
  // only when its verdict is asked for in the run's tenant.
  it("names the run's tenant when it asks an Agent state's validator and judges for a verdict", async () => {
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(
      baseDefinition(
        {
          WRITE: {
            kind: "Agent",
            agent: "my-writer",
            input: "go",
            pre_execution_validator: "my-gate",
            judges: [{ agent_id: "my-judge", weight: 1.0 }],
            transitions: [],
          },
        },
        "WRITE",
      ),
    );
    const completed = { status: "completed", output: "done", iterations: 1 };
    activityMocks.executeAgentActivity.mockResolvedValue(completed);
    terminalActivityMocks.executeAgentActivity.mockResolvedValue(completed);
    activityMocks.validateOutputActivity.mockResolvedValue({
      score: 0.9,
      confidence: 0.9,
      binary_valid: true,
      reasoning: "",
    });

    await aegis_workflow({
      workflow_id: "wf-1",
      input: {},
      tenant_id: "u-test",
    });

    const asked = activityMocks.validateOutputActivity.mock.calls.map(
      (call) => [call[0].judges[0].agent_id, call[0].tenantId],
    );
    expect(asked).toEqual([
      ["my-gate", "u-test"],
      ["my-judge", "u-test"],
    ]);
  });

  it("names the run's tenant on the ParallelContainerRun activity", async () => {
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(
      baseDefinition(
        {
          CHECKS: {
            kind: "ParallelContainerRun",
            parallel_container_steps: [
              { name: "a", image: "alpine:3.20", command: ["true"] },
            ],
            transitions: [],
          },
        },
        "CHECKS",
      ),
    );
    activityMocks.executeParallelContainerRunActivity.mockResolvedValue({
      results: [
        { name: "a", exit_code: 0, stdout: "", stderr: "", duration_ms: 1 },
      ],
      overall_success: true,
      succeeded: 1,
      failed: 0,
      completion: "all_succeed",
    });

    await aegis_workflow({
      workflow_id: "wf-1",
      input: {},
      tenant_id: "u-test",
    });

    const call =
      activityMocks.executeParallelContainerRunActivity.mock.calls[0][0];
    expect(call.tenant_id).toBe("u-test");
  });

  it("sends no network when the state names none", async () => {
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(
      baseDefinition(
        {
          BUILD: {
            kind: "ContainerRun",
            container_run_image: "node:24",
            container_run_command: ["npm", "test"],
            transitions: [],
          },
        },
        "BUILD",
      ),
    );

    await aegis_workflow({ workflow_id: "wf-1", input: {} });

    const call = activityMocks.executeContainerRunActivity.mock.calls[0][0];
    expect(call.network).toBeUndefined();
  });
});

// The Forge's repository entry on the blackboard: the run's first prepared
// repository, with its path inside the step's container, and nothing more.
describe("the run's repository on the blackboard", () => {
  beforeEach(() => {
    for (const fn of Object.values(activityMocks)) {
      fn.mockReset();
    }
    activityMocks.publishEventActivity.mockResolvedValue(undefined);
    activityMocks.executeAgentActivity.mockResolvedValue({
      status: "completed",
      output: "{}",
      iterations: 1,
    });
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(
      baseDefinition(
        {
          ANALYZE: {
            kind: "Agent",
            agent: "requirements-analyst",
            input: "read {{repository.path}} on {{repository.branch}}",
            transitions: [],
          },
        },
        "ANALYZE",
      ),
    );
  });

  it("writes the first prepared entry as `repository`, with no binding and no author", async () => {
    const result = await aegis_workflow({
      workflow_id: "wf-1",
      input: {},
      repositories: [
        {
          binding_id: "0b5f1c9e-2a54-4f43-9c43-7d3f1d6e2a10",
          branch: "aegis/run-exec-123",
          author: { name: "Jeshua", email: "jeshua@100monkeys.ai" },
          label: "aegis-examples",
          ref: "main",
          started_from: "352a61f3",
        },
        {
          binding_id: "6f1d0b8e-9c7a-4a8e-8b3e-2d4c5f6a7b8c",
          branch: "aegis/run-exec-123",
          label: "second",
          ref: "main",
          started_from: "0000000",
        },
      ],
    });

    expect(result.blackboard?.repository).toEqual({
      label: "aegis-examples",
      path: "/workspace/aegis-examples",
      branch: "aegis/run-exec-123",
      ref: "main",
      started_from: "352a61f3",
      tests: null,
    });
    expect(activityMocks.executeAgentActivity.mock.calls[0][0].input).toBe(
      "read /workspace/aegis-examples on aegis/run-exec-123",
    );
  });

  it("copies the prepared entry's tracked test files as `repository.tests`", async () => {
    const result = await aegis_workflow({
      workflow_id: "wf-1",
      input: {},
      repositories: [
        {
          binding_id: "0b5f1c9e-2a54-4f43-9c43-7d3f1d6e2a10",
          branch: "aegis/run-exec-123",
          label: "aegis-examples",
          ref: "main",
          started_from: "352a61f3",
          tests: ["test/test_readme.py", "test/test_cli.py"],
        },
      ],
    });

    expect(result.blackboard?.repository).toEqual({
      label: "aegis-examples",
      path: "/workspace/aegis-examples",
      branch: "aegis/run-exec-123",
      ref: "main",
      started_from: "352a61f3",
      tests: ["test/test_readme.py", "test/test_cli.py"],
    });
  });

  it("writes `repository.tests` as null when the prepared entry carries no `tests`", async () => {
    const result = await aegis_workflow({
      workflow_id: "wf-1",
      input: {},
      repositories: [
        {
          binding_id: "0b5f1c9e-2a54-4f43-9c43-7d3f1d6e2a10",
          branch: "aegis/run-exec-123",
          label: "aegis-examples",
          ref: "main",
          started_from: "352a61f3",
        },
      ],
    });

    expect(result.blackboard?.repository).toHaveProperty("tests", null);
  });

  it("writes nulls for the fields the entry does not carry", async () => {
    const result = await aegis_workflow({
      workflow_id: "wf-1",
      input: {},
      repositories: [
        {
          binding_id: "0b5f1c9e-2a54-4f43-9c43-7d3f1d6e2a10",
          branch: "aegis/run-exec-123",
        },
      ],
    });

    expect(result.blackboard?.repository).toEqual({
      label: null,
      path: null,
      branch: "aegis/run-exec-123",
      ref: null,
      started_from: null,
      tests: null,
    });
  });

  it("writes no `repository` for a run that holds none", async () => {
    const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

    expect(result.blackboard).not.toHaveProperty("repository");
  });
});

// The Forge's two gates: a person at a Human state reads the prompt rendered
// against the blackboard, and a "no" carries the person's words back into the
// state it re-enters, through the transition's `feedback:`.
describe("a Human gate shows its rendered prompt and carries the person's feedback", () => {
  /** The signals a person sends, one per Human state reached, in order:
   *  the response, the optional feedback (null when absent), and the
   *  optional sub of the person who answered. */
  let signals: Array<[string, (string | null)?, (string | null)?]>;

  beforeEach(() => {
    for (const fn of Object.values(activityMocks)) {
      fn.mockReset();
    }
    vi.mocked(setHandler).mockClear();
    activityMocks.publishEventActivity.mockResolvedValue(undefined);
    activityMocks.executeAgentActivity.mockResolvedValue({
      status: "completed",
      output: { summary: "R1. The judge is code-quality-judge." },
      iterations: 1,
    });
    signals = [];
    // A Human state waits on its signal: deliver the next one to the
    // workflow's registered `humanInput` handler, then read the predicate.
    vi.mocked(condition).mockImplementation((async (
      predicate: () => boolean,
    ) => {
      // A state's bound waits on its step, not on a signal: let the step
      // run, and deliver nothing to a wait its step ended.
      for (let i = 0; i < 50 && !predicate(); i++) await Promise.resolve();
      if (predicate()) return true;
      const next = signals.shift();
      if (next) {
        const handler = vi.mocked(setHandler).mock.calls.at(-1)?.[1] as (
          ...args: Array<string | null | undefined>
        ) => void;
        handler(...next);
      }
      return predicate();
    }) as typeof condition);
  });

  function gateDefinition(analyzeInput: string) {
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(
      baseDefinition(
        {
          ANALYZE: {
            kind: "Agent",
            agent: "requirements-analyst",
            input: analyzeInput,
            transitions: [{ condition: "on_success", target: "APPROVE" }],
          },
          APPROVE: {
            kind: "Human",
            timeout: "3600s",
            prompt:
              "Approve the requirements for {{input.task}}:\n{{ANALYZE.output.summary}}",
            transitions: [
              { condition: "input_equals_yes", target: "DONE" },
              {
                condition: "input_equals_no",
                target: "ANALYZE",
                feedback: "{{human.feedback}}",
              },
            ],
          },
          DONE: {
            kind: "Action",
            action: "update_blackboard",
            args: { note: "true" },
            transitions: [],
          },
        },
        "ANALYZE",
      ),
    );
  }

  function humanInputRequested() {
    return activityMocks.publishEventActivity.mock.calls
      .map((call) => call[0])
      .filter((event) => event.event_type === "HumanInputRequested");
  }

  it("emits HumanInputRequested with the prompt rendered against the blackboard and the prior states' outputs", async () => {
    gateDefinition("{{input.task}}");
    signals.push(["yes"]);

    const result = await aegis_workflow({
      workflow_id: "wf-1",
      input: { task: "name the judge" },
    });

    expect(result.status).toBe("completed");
    expect(humanInputRequested()).toHaveLength(1);
    expect(humanInputRequested()[0].prompt).toBe(
      "Approve the requirements for name the judge:\nR1. The judge is code-quality-judge.",
    );
  });

  it("puts a 'no' with feedback on the blackboard's human.feedback and in the re-entered state's rendered input", async () => {
    gateDefinition(
      "{{input.task}}{{#if human.feedback}}\nSent back: {{human.feedback}}{{/if}}",
    );
    signals.push(["no", "Name the judge in agents/forge only."], ["yes"]);

    const result = await aegis_workflow({
      workflow_id: "wf-1",
      input: { task: "name the judge" },
    });

    expect(result.status).toBe("completed");
    const inputs = activityMocks.executeAgentActivity.mock.calls.map(
      (call) => call[0].input,
    );
    expect(inputs).toEqual([
      "name the judge",
      "name the judge\nSent back: Name the judge in agents/forge only.",
    ]);
    expect(result.blackboard?.human).toEqual({
      response: "yes",
      feedback: "",
    });
    expect(humanInputRequested()).toHaveLength(2);
  });

  it("keeps the feedback a 'no' carried on the blackboard until the state re-entered has read it", async () => {
    gateDefinition("{{input.task}}");
    signals.push(["no", "Name the judge in agents/forge only."]);
    // The second visit to APPROVE times out with no default: the run fails
    // there, holding the blackboard as the re-entered ANALYZE left it.
    const result = await aegis_workflow({
      workflow_id: "wf-1",
      input: { task: "name the judge" },
    });

    expect(result.status).toBe("failed");
    expect(result.blackboard?.APPROVE).toEqual({
      response: "no",
      feedback: "Name the judge in agents/forge only.",
      timeout: false,
    });
    expect(result.blackboard?.human).toEqual({
      response: "no",
      feedback: "Name the judge in agents/forge only.",
    });
  });

  it("answers a signal with no feedback with an empty human.feedback", async () => {
    gateDefinition("{{input.task}}");
    signals.push(["no"], ["yes"]);

    const result = await aegis_workflow({
      workflow_id: "wf-1",
      input: { task: "name the judge" },
    });

    expect(result.status).toBe("completed");
    expect(result.blackboard?.APPROVE).toEqual({
      response: "yes",
      timeout: false,
    });
    expect(activityMocks.executeAgentActivity).toHaveBeenCalledTimes(2);
  });

  // Run `9f279438` (2026-10-12): Zaru answered a yes/no gate "approved", no
  // transition matched, and the run completed with nothing done. A word the
  // gate does not take never leaves it: the gate is posted again, opening with
  // the refusal, and waits for an answer it takes.
  const GATE_PROMPT =
    "Approve the requirements for name the judge:\nR1. The judge is code-quality-judge.";

  it("keeps a yes/no gate signalled 'approved' at the gate and posts it again opening with the refusal", async () => {
    gateDefinition("{{input.task}}");
    signals.push(["approved", "Approved: proceed with the design."]);

    const result = await aegis_workflow({
      workflow_id: "wf-1",
      input: { task: "name the judge" },
    });

    // No answer the gate takes ever came: the gate times out there.
    expect(result.status).toBe("failed");
    expect(humanInputRequested()).toHaveLength(2);
    expect(humanInputRequested()[1].prompt).toBe(
      `"approved" is not an answer this gate takes; answer yes or no.\n\n${GATE_PROMPT}`,
    );
    // It waits again within what is left of the gate's timeout. The waits
    // before the gate's are ANALYZE's bound, at 3600 s and then widened to
    // its agent's limit.
    const waits = vi
      .mocked(condition)
      .mock.calls.map((call) => call[1])
      .slice(-2);
    expect(vi.mocked(condition).mock.calls).toHaveLength(4);
    expect(waits[1]).toBeLessThanOrEqual(waits[0] as number);
  });

  it("advances to the yes transition's target on 'yes' after a refused word", async () => {
    gateDefinition("{{input.task}}");
    signals.push(["approved"], ["yes"]);

    const result = await aegis_workflow({
      workflow_id: "wf-1",
      input: { task: "name the judge" },
    });

    expect(result.status).toBe("completed");
    expect(result.final_state).toBe("DONE");
    expect(activityMocks.executeAgentActivity).toHaveBeenCalledTimes(1);
    expect(result.blackboard?.APPROVE).toEqual({
      response: "yes",
      timeout: false,
    });
    expect(humanInputRequested()).toHaveLength(2);
  });

  function shipGateDefinition() {
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(
      baseDefinition(
        {
          APPROVE: {
            kind: "Human",
            timeout: "3600s",
            prompt: "Ship it?",
            transitions: [
              { condition: "input_equals", value: "ship", target: "DONE" },
            ],
          },
          DONE: {
            kind: "Action",
            action: "update_blackboard",
            args: { note: "true" },
            transitions: [],
          },
        },
        "APPROVE",
      ),
    );
  }

  it("accepts 'ship' at an input_equals: ship gate", async () => {
    shipGateDefinition();
    signals.push(["ship"]);

    const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

    expect(result.status).toBe("completed");
    expect(result.final_state).toBe("DONE");
    expect(humanInputRequested()).toHaveLength(1);
  });

  it("posts an input_equals: ship gate again on 'yes', and advances on 'ship'", async () => {
    shipGateDefinition();
    signals.push(["yes"], ["ship"]);

    const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

    expect(result.status).toBe("completed");
    expect(result.final_state).toBe("DONE");
    expect(humanInputRequested().map((event) => event.prompt)).toEqual([
      "Ship it?",
      '"yes" is not an answer this gate takes; answer ship.\n\nShip it?',
    ]);
  });

  // A control of the person's (the gate card, Zaru ADR-0058 Update
  // `gate-card-2026-10-13`) answers a gate from its event alone: the event
  // names the gate's state, the words it takes and when it stops waiting.
  describe("the gate's event carries its state, its words and its deadline", () => {
    const POSTED_AT = "2026-10-13T02:40:00.000Z";
    const EXPIRES_AT = "2026-10-13T03:40:00.000Z";

    beforeEach(() => {
      vi.useFakeTimers({ toFake: ["Date"] });
      vi.setSystemTime(new Date(POSTED_AT));
    });

    afterEach(() => {
      vi.useRealTimers();
    });

    /** The Forge's two gates, as `the-forge.yaml` writes them. */
    function forgeGatesDefinition() {
      activityMocks.fetchWorkflowDefinition.mockResolvedValue(
        baseDefinition(
          {
            ANALYZE: {
              kind: "Agent",
              agent: "requirements-analyst",
              input: "{{input.task}}",
              transitions: [
                {
                  condition: "on_success",
                  target: "AWAIT_REQUIREMENTS_APPROVAL",
                },
              ],
            },
            AWAIT_REQUIREMENTS_APPROVAL: {
              kind: "Human",
              timeout: "3600s",
              prompt: "# The Forge: approve the requirements",
              transitions: [
                { condition: "input_equals_yes", target: "ARCHITECT" },
                {
                  condition: "input_equals_no",
                  target: "ANALYZE",
                  feedback: "{{human.feedback}}",
                },
              ],
            },
            ARCHITECT: {
              kind: "Agent",
              agent: "architect-agent",
              input: "{{input.task}}",
              transitions: [
                { condition: "on_success", target: "AWAIT_ARCH_APPROVAL" },
              ],
            },
            AWAIT_ARCH_APPROVAL: {
              kind: "Human",
              timeout: "3600s",
              prompt: "# The Forge: approve the design",
              transitions: [
                { condition: "input_equals_yes", target: "DONE" },
                {
                  condition: "input_equals_no",
                  target: "ARCHITECT",
                  feedback: "{{human.feedback}}",
                },
              ],
            },
            DONE: {
              kind: "Action",
              action: "update_blackboard",
              args: { note: "true" },
              transitions: [],
            },
          },
          "ANALYZE",
        ),
      );
    }

    it("posts each of the Forge's two gates with its state name, responses yes and no, and a deadline one timeout after the post", async () => {
      forgeGatesDefinition();
      signals.push(["yes"], ["yes"]);

      const result = await aegis_workflow({
        workflow_id: "wf-1",
        input: { task: "name the judge" },
      });

      expect(result.status).toBe("completed");
      const gates = humanInputRequested();
      expect(gates).toHaveLength(2);
      expect(
        gates.map(({ state_name, responses, expires_at }) => ({
          state_name,
          responses,
          expires_at,
        })),
      ).toEqual([
        {
          state_name: "AWAIT_REQUIREMENTS_APPROVAL",
          responses: ["yes", "no"],
          expires_at: EXPIRES_AT,
        },
        {
          state_name: "AWAIT_ARCH_APPROVAL",
          responses: ["yes", "no"],
          expires_at: EXPIRES_AT,
        },
      ]);
      for (const gate of gates) {
        expect(Date.parse(gate.expires_at) - Date.parse(gate.timestamp)).toBe(
          3600 * 1000,
        );
      }
    });

    it("re-posts a gate after a refused word with its state name, its words and its first post's deadline", async () => {
      gateDefinition("{{input.task}}");
      // Ten minutes pass before the refused word, and ten more before the
      // answer: the gate's deadline stays one timeout after its first post.
      const deliver = vi.mocked(condition).getMockImplementation()!;
      vi.mocked(condition).mockImplementation((async (
        predicate: () => boolean,
        timeout?: number | string,
      ) => {
        // Time passes at the gate, not while a state's bound waits on a
        // step that ends at once.
        for (let i = 0; i < 50 && !predicate(); i++) await Promise.resolve();
        if (predicate()) return true;
        vi.setSystemTime(Date.now() + 10 * 60 * 1000);
        return deliver(predicate, timeout as number);
      }) as typeof condition);
      signals.push(["approved"], ["yes"]);

      const result = await aegis_workflow({
        workflow_id: "wf-1",
        input: { task: "name the judge" },
      });

      expect(result.status).toBe("completed");
      const gates = humanInputRequested();
      expect(gates).toHaveLength(2);
      expect(gates[1].prompt).toMatch(
        /^"approved" is not an answer this gate takes; answer yes or no\./,
      );
      for (const gate of gates) {
        expect(gate.state_name).toBe("APPROVE");
        expect(gate.responses).toEqual(["yes", "no"]);
        expect(gate.expires_at).toBe(EXPIRES_AT);
      }
    });

    it("posts a gate with no word transitions with responses []", async () => {
      activityMocks.fetchWorkflowDefinition.mockResolvedValue(
        baseDefinition(
          {
            NOTE: {
              kind: "Human",
              timeout: "600s",
              prompt: "Anything to add?",
              transitions: [{ condition: "always", target: "DONE" }],
            },
            DONE: {
              kind: "Action",
              action: "update_blackboard",
              args: { note: "true" },
              transitions: [],
            },
          },
          "NOTE",
        ),
      );
      signals.push(["ship it on Friday"]);

      const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

      expect(result.status).toBe("completed");
      const gates = humanInputRequested();
      expect(gates).toHaveLength(1);
      expect(gates[0].state_name).toBe("NOTE");
      expect(gates[0].responses).toEqual([]);
      expect(gates[0].expires_at).toBe("2026-10-13T02:50:00.000Z");
    });
  });

  // Zaru ADR-0058, Update `gate-card-2026-10-13`, D5n: an answered gate's
  // history names who answered. The signal's optional third argument is the
  // answerer's sub; the gate's WorkflowStateExited carries it beside the
  // response, the feedback and the timeout flag.
  describe("the gate's exit event names who answered", () => {
    function gateExited() {
      return activityMocks.publishEventActivity.mock.calls
        .map((call) => call[0])
        .filter(
          (event) =>
            event.event_type === "WorkflowStateExited" &&
            event.state_name === "APPROVE",
        );
    }

    it("carries answered_by from a signal that names the answerer", async () => {
      gateDefinition("{{input.task}}");
      signals.push(["yes", null, "u-test"]);

      const result = await aegis_workflow({
        workflow_id: "wf-1",
        input: { task: "name the judge" },
      });

      expect(result.status).toBe("completed");
      expect(gateExited()).toHaveLength(1);
      expect(gateExited()[0].output).toStrictEqual({
        response: "yes",
        timeout: false,
        answered_by: "u-test",
      });
    });

    it("carries answered_by beside the feedback of a signal that gives both", async () => {
      gateDefinition("{{input.task}}");
      signals.push(["no", "Name the judge only.", "u-test"], ["yes"]);

      const result = await aegis_workflow({
        workflow_id: "wf-1",
        input: { task: "name the judge" },
      });

      expect(result.status).toBe("completed");
      expect(gateExited().map((event) => event.output)).toStrictEqual([
        {
          response: "no",
          feedback: "Name the judge only.",
          timeout: false,
          answered_by: "u-test",
        },
        { response: "yes", timeout: false },
      ]);
    });

    it("carries no answered_by from a signal that does not name the answerer", async () => {
      gateDefinition("{{input.task}}");
      signals.push(["yes"]);

      const result = await aegis_workflow({
        workflow_id: "wf-1",
        input: { task: "name the judge" },
      });

      expect(result.status).toBe("completed");
      expect(gateExited()).toHaveLength(1);
      expect(gateExited()[0].output).toStrictEqual({
        response: "yes",
        timeout: false,
      });
    });

    it("carries no answered_by from a signal whose feedback and answerer are null", async () => {
      gateDefinition("{{input.task}}");
      signals.push(["yes", null, null]);

      const result = await aegis_workflow({
        workflow_id: "wf-1",
        input: { task: "name the judge" },
      });

      expect(result.status).toBe("completed");
      expect(gateExited()).toHaveLength(1);
      expect(gateExited()[0].output).toStrictEqual({
        response: "yes",
        timeout: false,
      });
    });

    it("carries no answered_by when the gate times out on its default response", async () => {
      activityMocks.fetchWorkflowDefinition.mockResolvedValue(
        baseDefinition(
          {
            APPROVE: {
              kind: "Human",
              timeout: "600s",
              prompt: "Ship it?",
              default_response: "no",
              transitions: [
                { condition: "input_equals_yes", target: "DONE" },
                { condition: "input_equals_no", target: "DONE" },
              ],
            },
            DONE: {
              kind: "Action",
              action: "update_blackboard",
              args: { note: "true" },
              transitions: [],
            },
          },
          "APPROVE",
        ),
      );

      const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

      expect(result.status).toBe("completed");
      expect(gateExited()).toHaveLength(1);
      expect(gateExited()[0].output).toStrictEqual({
        response: "no",
        timeout: true,
      });
    });
  });
});

// An `Action` state is the workflow's own deterministic operation: the
// orchestrator sends it as `{kind: "Action", action, args}` with no `command`
// or `env`, and the worker renders `args` and dispatches on `action`, never
// through a shell.
describe("an Action state runs the workflow's own operation", () => {
  beforeEach(() => {
    for (const fn of Object.values(activityMocks)) {
      fn.mockReset();
    }
    activityMocks.publishEventActivity.mockResolvedValue(undefined);
    activityMocks.executeAgentActivity.mockResolvedValue({
      status: "completed",
      output: "{}",
      iterations: 1,
    });
  });

  // The shape of `email-inbox-triage`'s SEED and RECONCILE states, as an action.
  function seedDefinition(): TemporalWorkflowDefinition {
    return {
      ...baseDefinition(
        {
          SEED: {
            kind: "Action",
            action: "update_blackboard",
            args: {
              mailbox: "{{input.mailbox}}",
              page_prefix:
                "{{default input.page_prefix workflow.context.page_prefix}}",
            },
            transitions: [{ condition: "on_success", target: "RECONCILE" }],
          },
          RECONCILE: {
            kind: "Agent",
            agent: "email-loop-clerk",
            input:
              "mailbox {{blackboard.mailbox}}, prefix {{blackboard.page_prefix}}",
            transitions: [],
          },
        },
        "SEED",
      ),
      context: { page_prefix: "outreach" },
    };
  }

  it("update_blackboard writes its rendered args onto the blackboard, and no command runs", async () => {
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(seedDefinition());

    const result = await aegis_workflow({
      workflow_id: "wf-1",
      input: { mailbox: "jeshua@100monkeys.ai", page_prefix: "" },
    });

    expect(activityMocks.runRepositoryActionActivity).not.toHaveBeenCalled();
    expect(activityMocks.executeAgentActivity.mock.calls[0][0].input).toBe(
      "mailbox jeshua@100monkeys.ai, prefix outreach",
    );
    expect(result.status).toBe("completed");
    expect(result.blackboard?.mailbox).toBe("jeshua@100monkeys.ai");
    expect(result.blackboard?.SEED).toEqual({
      status: "success",
      exit_code: 0,
      updated: ["mailbox", "page_prefix"],
    });
  });

  it("renders args against the prior states' outputs, as an Agent state's input is rendered", async () => {
    activityMocks.runRepositoryActionActivity.mockResolvedValue({
      commit_sha: "abc1234",
      branch: "aegis/run-exec-123",
      ref: "main",
    });
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(
      baseDefinition(
        {
          COMMIT: {
            kind: "Action",
            action: "repository_commit",
            args: { message: "the-forge: {{input.task}}" },
            transitions: [{ condition: "on_success", target: "COMPLETE" }],
          },
          COMPLETE: {
            kind: "Action",
            action: "update_blackboard",
            args: {
              outcome: "committed {{COMMIT.output.commit_sha}}",
              branch: "{{blackboard.COMMIT.output.branch}}",
            },
            transitions: [],
          },
        },
        "COMMIT",
      ),
    );

    const result = await aegis_workflow({
      workflow_id: "wf-1",
      input: { task: "name the judge" },
    });

    expect(result.status).toBe("completed");
    expect(result.blackboard?.outcome).toBe("committed abc1234");
    expect(result.blackboard?.branch).toBe("aegis/run-exec-123");
  });

  it.each([
    "input",
    "intent",
    "tenant_id",
    "attachments",
    "workflow",
    "blackboard",
    "human",
    "repository",
    "workspace_volume_id",
    "workspace_volume_id_remote_path",
    "data_volume_id",
    "SEED",
    "RECONCILE",
  ])(
    "update_blackboard refuses the reserved key '%s', fails the state and writes nothing",
    async (key) => {
      const definition = seedDefinition();
      definition.states.SEED.args = {
        mailbox: "{{input.mailbox}}",
        [key]: "overwritten",
      };
      activityMocks.fetchWorkflowDefinition.mockResolvedValue(definition);

      const result = await aegis_workflow({
        workflow_id: "wf-1",
        input: { mailbox: "jeshua@100monkeys.ai" },
      });

      expect(result.status).toBe("failed");
      expect(result.error).toBe(
        `update_blackboard cannot write the reserved key '${key}'.`,
      );
      expect(result.final_state).toBe("SEED");
      expect(activityMocks.executeAgentActivity).not.toHaveBeenCalled();
      expect(result.blackboard?.mailbox).toBeUndefined();
      expect(result.blackboard?.SEED).toBeUndefined();
    },
  );

  // aegis-architecture ITEM-311: a Subworkflow state's result key is held
  // to the keys update_blackboard refuses, before its child starts.
  it.each([
    "tenant_id",
    "human",
    "repository",
    "intent",
    "data_volume_id",
    "CHILD",
  ])(
    "a Subworkflow state refuses the reserved result key '%s' before its child starts",
    async (key) => {
      activityMocks.fetchWorkflowDefinition.mockResolvedValue(
        baseDefinition(
          {
            CHILD: {
              kind: "Subworkflow",
              subworkflow_id: "child-workflow",
              subworkflow_result_key: key,
              transitions: [],
            },
          },
          "CHILD",
        ),
      );

      const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

      expect(result.status).toBe("failed");
      expect(result.error).toBe(
        `Subworkflow state 'CHILD' cannot write its result to the reserved key '${key}'.`,
      );
    },
  );

  // aegis-architecture ITEM-311: a visit made on an older worker has its
  // child in its history, so it is repeated as it was.
  it("a Subworkflow state an older worker already passed keeps its result key", async () => {
    patchModel.passedBefore.add("subworkflow-result-key:CHILD:1");
    groupMocks.executeChild.mockReset();
    groupMocks.executeChild.mockResolvedValue({ status: "completed" });
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(
      baseDefinition(
        {
          CHILD: {
            kind: "Subworkflow",
            subworkflow_id: "child-workflow",
            subworkflow_result_key: "human",
            transitions: [],
          },
        },
        "CHILD",
      ),
    );

    try {
      const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

      expect(result.error).toBeUndefined();
      expect(result.status).toBe("completed");
      expect(groupMocks.executeChild).toHaveBeenCalledTimes(1);
    } finally {
      patchModel.passedBefore.clear();
    }
  });

  // A child that is not waited for has no result, so no key is written.
  it("a Subworkflow state that does not wait for its child is not held to a result key", async () => {
    groupMocks.startChild.mockReset();
    groupMocks.startChild.mockResolvedValue(undefined);
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(
      baseDefinition(
        {
          CHILD: {
            kind: "Subworkflow",
            subworkflow_id: "child-workflow",
            subworkflow_mode: "fire_and_forget",
            subworkflow_result_key: "human",
            transitions: [],
          },
        },
        "CHILD",
      ),
    );

    const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

    expect(result.error).toBeUndefined();
    expect(result.status).toBe("completed");
    expect(groupMocks.startChild).toHaveBeenCalledTimes(1);
  });

  // AEGIS ITEM-176: the orchestrator takes a workspace's storage path from
  // its volume record, so an Agent state never sends one, whatever the run's
  // blackboard holds.
  it("never sends a workspace storage path with an Agent state", async () => {
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(seedDefinition());

    await aegis_workflow({
      workflow_id: "wf-1",
      input: { mailbox: "jeshua@100monkeys.ai" },
      blackboard: {
        workspace_volume_id: "6f0c1a52-5b1e-4f4e-9a57-2b5d1c0e7a11",
        workspace_volume_id_remote_path: "/aegis/volumes",
      },
    });

    expect(activityMocks.executeAgentActivity).toHaveBeenCalled();
    for (const [params] of activityMocks.executeAgentActivity.mock.calls) {
      expect(params.workspaceRemotePath).toBeUndefined();
    }
  });

  // AEGIS ITEM-46 (ADR-015 clause 3, ADR-019 clause 1): registration refuses a
  // state named after a blackboard key, so a state's output never replaces
  // the caller's intent. A workflow with ordinary state names renders the
  // caller's intent unchanged after a state has run and written its output.
  it("renders {{intent}} as the caller's intent after a state with an ordinary name has run", async () => {
    const definition = seedDefinition();
    definition.states.RECONCILE.input = "the caller asked: {{intent}}";
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(definition);

    const result = await aegis_workflow({
      workflow_id: "wf-1",
      input: { mailbox: "jeshua@100monkeys.ai" },
      intent: "triage the inbox",
    });

    expect(result.status).toBe("completed");
    const call = activityMocks.executeAgentActivity.mock.calls[0][0];
    expect(call.input).toBe("the caller asked: triage the inbox");
    expect(call.intent).toBe("triage the inbox");
    expect(result.blackboard?.SEED).toEqual(
      expect.objectContaining({ status: "success" }),
    );
  });

  it.each([
    ["repository_diff", "diff", undefined, undefined],
    [
      "repository_commit",
      "commit",
      { message: "the-forge: {{input.task}}" },
      "the-forge: name the judge",
    ],
    ["repository_land", "land", undefined, undefined],
    ["tree_diff", "tree_diff", undefined, undefined],
    [
      "tree_write",
      "tree_write",
      { message: "carbon-forge: {{input.task}}" },
      "carbon-forge: name the judge",
    ],
    [
      "tree_land",
      "tree_land",
      { message: "carbon-forge: {{input.task}}" },
      "carbon-forge: name the judge",
    ],
    [
      "tree_cut",
      "tree_cut",
      { cut: "forge/{{input.task}}" },
      "forge/name the judge",
    ],
    [
      "archive_render",
      "archive_render",
      { cut: "forge/{{input.task}}" },
      "forge/name the judge",
    ],
    ["archive_push", "archive_push", undefined, undefined],
    [
      "archive_deploy_wait",
      "archive_deploy_wait",
      { cut: "forge/{{input.task}}" },
      "forge/name the judge",
    ],
    [
      "archive_deploy_wait",
      "archive_deploy_wait",
      {
        message:
          '{"cut": "forge-pilot", "timeout_seconds": 2400, "no_run_grace_seconds": 600}',
      },
      '{"cut": "forge-pilot", "timeout_seconds": 2400, "no_run_grace_seconds": 600}',
    ],
  ])(
    "'%s' calls the repository action '%s' for the run, and never a system command",
    async (name, action, args, message) => {
      activityMocks.runRepositoryActionActivity.mockResolvedValue({
        commit_sha: action === "diff" ? undefined : "abc1234",
        branch: "aegis/run-exec-123",
        ref: "main",
        diff: action === "diff" ? "diff --git a/x b/x" : undefined,
      });
      activityMocks.fetchWorkflowDefinition.mockResolvedValue(
        baseDefinition(
          {
            STEP: {
              kind: "Action",
              action: name,
              ...(args === undefined ? {} : { args }),
              transitions: [],
            },
          },
          "STEP",
        ),
      );

      const result = await aegis_workflow({
        workflow_id: "wf-1",
        input: { task: "name the judge" },
        tenant_id: "tenant-a",
      });

      expect(activityMocks.runRepositoryActionActivity).toHaveBeenCalledTimes(
        1,
      );
      expect(activityMocks.runRepositoryActionActivity).toHaveBeenCalledWith({
        workflow_execution_id: "exec-123",
        action,
        message,
        state_name: "STEP",
        tenant_id: "tenant-a",
      });
      expect(result.status).toBe("completed");
      expect(result.blackboard?.STEP).toEqual({
        status: "success",
        exit_code: 0,
        output: {
          commit_sha: action === "diff" ? undefined : "abc1234",
          branch: "aegis/run-exec-123",
          ref: "main",
          diff: action === "diff" ? "diff --git a/x b/x" : undefined,
        },
      });
    },
  );

  // AEGIS ADR-164, Update of 2026-12-16, item 3: the orchestrator's gate
  // decides a step's call from its state in the run's registered manifest,
  // so each step names its state.
  it("a repository step and a host step name the state they are", async () => {
    activityMocks.runRepositoryActionActivity.mockResolvedValue({
      commit_sha: "abc1234",
      branch: "aegis/run-exec-123",
      ref: "main",
      diff: undefined,
    });
    terminalActivityMocks.runHostActionActivity.mockResolvedValue({
      result_json: "{}",
      ok: true,
    });
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(
      baseDefinition(
        {
          SHIP: {
            kind: "Action",
            action: "tree_cut",
            args: { cut: "release-1" },
            transitions: [{ condition: "on_success", target: "APPLY" }],
          },
          APPLY: {
            kind: "Action",
            action: "host_state_apply",
            args: { name: "web" },
            transitions: [],
          },
        },
        "SHIP",
      ),
    );

    await aegis_workflow({
      workflow_id: "wf-1",
      input: {},
      tenant_id: "tenant-a",
    });

    expect(activityMocks.runRepositoryActionActivity).toHaveBeenCalledWith(
      expect.objectContaining({ action: "tree_cut", state_name: "SHIP" }),
    );
    expect(terminalActivityMocks.runHostActionActivity).toHaveBeenCalledWith(
      expect.objectContaining({
        action: "host_state_apply",
        state_name: "APPLY",
      }),
    );
  });

  // Carbon Forge ADR-0228 D5: an alert raised or resolved in the run's
  // workspace. The state's rendered arguments ride the message as one JSON
  // object of strings, which the orchestrator reads; the alert's key comes
  // back as `ref` and the outcome as `branch`.
  it.each([
    [
      "alert_raise",
      {
        source: "aegis",
        severity: "high",
        subject: "The deploy of {{input.task}} failed",
        dedupe_key: "deploy:main",
        details: '{"stage": "deploy"}',
      },
      {
        source: "aegis",
        severity: "high",
        subject: "The deploy of name the judge failed",
        dedupe_key: "deploy:main",
        details: '{"stage": "deploy"}',
      },
      "raised",
    ],
    [
      "alert_resolve",
      { source: "aegis", dedupe_key: "deploy:main" },
      { source: "aegis", dedupe_key: "deploy:main" },
      "resolved",
    ],
    [
      "alert_heartbeat",
      { source: "{{input.task}}" },
      { source: "name the judge" },
      "",
    ],
  ])(
    "'%s' sends its rendered arguments to the orchestrator as one JSON message",
    async (action, args, rendered, outcome) => {
      activityMocks.runRepositoryActionActivity.mockResolvedValue({
        branch: outcome,
        ref: "ALERT-7",
        diff: `{"result":"${outcome}"}`,
      });
      activityMocks.fetchWorkflowDefinition.mockResolvedValue(
        baseDefinition(
          { ALERT: { kind: "Action", action, args, transitions: [] } },
          "ALERT",
        ),
      );

      const result = await aegis_workflow({
        workflow_id: "wf-1",
        input: { task: "name the judge" },
        tenant_id: "tenant-a",
      });

      expect(activityMocks.runRepositoryActionActivity).toHaveBeenCalledWith({
        workflow_execution_id: "exec-123",
        action,
        message: JSON.stringify(rendered),
        state_name: "ALERT",
        tenant_id: "tenant-a",
      });
      expect(result.status).toBe("completed");
      expect(result.blackboard?.ALERT).toEqual({
        status: "success",
        exit_code: 0,
        output: {
          commit_sha: undefined,
          branch: outcome,
          ref: "ALERT-7",
          diff: `{"result":"${outcome}"}`,
        },
      });
    },
  );

  it("a CUT state's args.cut reaches RunRepositoryAction as the message, and the cut and its snapshot are the output", async () => {
    activityMocks.runRepositoryActionActivity.mockResolvedValue({
      commit_sha: "snap-0001",
      branch: "",
      ref: "release-2026-10-17",
      diff: undefined,
    });
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(
      baseDefinition(
        {
          CUT: {
            kind: "Action",
            action: "tree_cut",
            args: { cut: "{{input.cut}}" },
            transitions: [],
          },
        },
        "CUT",
      ),
    );

    const result = await aegis_workflow({
      workflow_id: "wf-1",
      input: { cut: "release-2026-10-17" },
      tenant_id: "tenant-a",
    });

    expect(activityMocks.runRepositoryActionActivity).toHaveBeenCalledWith({
      workflow_execution_id: "exec-123",
      action: "tree_cut",
      message: "release-2026-10-17",
      state_name: "CUT",
      tenant_id: "tenant-a",
    });
    expect(result.status).toBe("completed");
    expect(result.blackboard?.CUT).toEqual({
      status: "success",
      exit_code: 0,
      output: {
        commit_sha: "snap-0001",
        branch: "",
        ref: "release-2026-10-17",
        diff: undefined,
      },
    });
  });

  // carbon-forge's DRIFT (AEGIS ADR-147 Update
  // `drift-report-at-the-gate-2026-10-23`): `drift_report` goes through
  // RunRepositoryAction with no message, the orchestrator's answer is the
  // state's output field for field, and DRIFT's own transitions take every
  // outcome on: draft_only (default true) to COMPLETE, else LAND.
  const driftStates = (): Record<string, unknown> => ({
    DRIFT: {
      kind: "Action",
      action: "drift_report",
      transitions: [
        {
          condition: "custom",
          expression: "(default input.draft_only true)",
          target: "COMPLETE",
        },
        { condition: "always", target: "LAND" },
      ],
    },
    COMPLETE: {
      kind: "Action",
      action: "update_blackboard",
      args: { outcome: "drafted" },
      transitions: [],
    },
    LAND: {
      kind: "Action",
      action: "update_blackboard",
      args: { outcome: "at the gate" },
      transitions: [],
    },
  });

  it("a DRIFT state's drift_report reaches RunRepositoryAction with no message, and the report's answer is the output unchanged", async () => {
    const report = JSON.stringify({
      report_sha256: "9f2c0e1a",
      findings: [{ class: "seam_changed_without_record", path: "src/a.ts" }],
      pending: [],
    });
    activityMocks.runRepositoryActionActivity.mockResolvedValue({
      commit_sha: "9f2c0e1a",
      branch:
        "seam_changed_without_record=1 seam_changed_with_record=0 pending=0",
      ref: "code/aegis-platform-deployment",
      diff: report,
    });
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(
      baseDefinition(
        {
          ...driftStates(),
          DRIFT: {
            ...(driftStates().DRIFT as object),
            args: { message: "carbon-forge: {{input.task}}" },
          },
        },
        "DRIFT",
      ),
    );

    const result = await aegis_workflow({
      workflow_id: "wf-1",
      input: { task: "name the judge" },
      tenant_id: "tenant-a",
    });

    expect(result.error).toBeUndefined();
    expect(activityMocks.runRepositoryActionActivity).toHaveBeenCalledTimes(1);
    expect(activityMocks.runRepositoryActionActivity).toHaveBeenCalledWith({
      workflow_execution_id: "exec-123",
      action: "drift_report",
      message: undefined,
      state_name: "DRIFT",
      tenant_id: "tenant-a",
    });
    expect(result.status).toBe("completed");
    expect(result.final_state).toBe("COMPLETE");
    expect(result.blackboard?.DRIFT).toEqual({
      status: "success",
      exit_code: 0,
      output: {
        commit_sha: "9f2c0e1a",
        branch:
          "seam_changed_without_record=1 seam_changed_with_record=0 pending=0",
        ref: "code/aegis-platform-deployment",
        diff: report,
      },
    });
  });

  it("a DRIFT state's refusal is its output's sentence and the run goes on to LAND when draft_only is false", async () => {
    const sentence = "The page .governed-seams has a malformed row: | src/** |";
    activityMocks.runRepositoryActionActivity.mockResolvedValue({
      branch: "",
      ref: "code/aegis-platform-deployment",
      sentence,
    });
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(
      baseDefinition(driftStates(), "DRIFT"),
    );

    const result = await aegis_workflow({
      workflow_id: "wf-1",
      input: { task: "name the judge", draft_only: false },
    });

    expect(result.error).toBeUndefined();
    expect(result.status).toBe("completed");
    expect(result.final_state).toBe("LAND");
    expect(result.blackboard?.outcome).toBe("at the gate");
    expect(result.blackboard?.DRIFT).toEqual({
      status: "failed",
      exit_code: 1,
      error: sentence,
      output: {
        commit_sha: undefined,
        branch: "",
        ref: "code/aegis-platform-deployment",
        diff: undefined,
        sentence,
      },
    });
  });

  it("a repository answer's sentence fails the state with that sentence, and on_failure takes it", async () => {
    const sentence =
      "the remote branch 'main' has commits this run does not have; nothing was landed";
    activityMocks.runRepositoryActionActivity.mockResolvedValue({
      branch: "aegis/run-exec-123",
      ref: "main",
      sentence,
    });
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(
      baseDefinition(
        {
          LAND: {
            kind: "Action",
            action: "repository_land",
            transitions: [
              { condition: "on_success", target: "COMPLETE" },
              { condition: "on_failure", target: "LAND_REFUSED" },
            ],
          },
          COMPLETE: {
            kind: "Action",
            action: "update_blackboard",
            args: { outcome: "landed" },
            transitions: [],
          },
          LAND_REFUSED: {
            kind: "Action",
            action: "update_blackboard",
            args: { outcome: "{{{LAND.output.sentence}}}" },
            transitions: [],
          },
        },
        "LAND",
      ),
    );

    const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

    expect(result.final_state).toBe("LAND_REFUSED");
    expect(result.blackboard?.LAND).toEqual({
      status: "failed",
      exit_code: 1,
      error: sentence,
      output: {
        commit_sha: undefined,
        branch: "aegis/run-exec-123",
        ref: "main",
        diff: undefined,
        sentence,
      },
    });
    expect(result.blackboard?.outcome).toBe(sentence);
  });

  it("an edge_daemon_release state reaches RunHostAction with its rendered args, and the run's hosts are the output", async () => {
    const hubRun = {
      hosts: [{ node_id: "spoke-1", ok: true, report: { changed: 1 } }],
      failed_hosts: 0,
    };
    terminalActivityMocks.runHostActionActivity.mockResolvedValue({
      result_json: JSON.stringify(hubRun),
      ok: true,
    });
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(
      baseDefinition(
        {
          RELEASE: {
            kind: "Action",
            action: "edge_daemon_release",
            args: {
              target: '{"Selector":{"tags":[{"Has":"member"}]}}',
              url: "https://releases.example/aegis-{{input.tag}}",
              sha256: "{{input.sha256}}",
            },
            transitions: [],
          },
        },
        "RELEASE",
      ),
    );

    const result = await aegis_workflow({
      workflow_id: "wf-1",
      input: { tag: "v9", sha256: "ab".repeat(32) },
      tenant_id: "tenant-a",
    });

    expect(result.error).toBeUndefined();
    expect(terminalActivityMocks.runHostActionActivity).toHaveBeenCalledTimes(
      1,
    );
    expect(terminalActivityMocks.runHostActionActivity).toHaveBeenCalledWith({
      workflow_execution_id: "exec-123",
      action: "edge_daemon_release",
      args: {
        target: '{"Selector":{"tags":[{"Has":"member"}]}}',
        url: "https://releases.example/aegis-v9",
        sha256: "ab".repeat(32),
      },
      state_name: "RELEASE",
      tenant_id: "tenant-a",
    });
    expect(activityMocks.runRepositoryActionActivity).not.toHaveBeenCalled();
    expect(result.blackboard?.RELEASE).toEqual({
      status: "success",
      exit_code: 0,
      output: { result: hubRun },
    });
  });

  it("an agent_create state reaches RunHostAction with its rendered manifest, and the registered agent is the output", async () => {
    const registered = {
      tool: "aegis.agent.create",
      validated: true,
      deployed: true,
      name: "example-skill",
      version: "1.0.0",
    };
    terminalActivityMocks.runHostActionActivity.mockResolvedValue({
      result_json: JSON.stringify(registered),
      ok: true,
    });
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(
      baseDefinition(
        {
          REGISTER: {
            kind: "Action",
            action: "agent_create",
            args: { manifest: "{{{input.manifest}}}" },
            transitions: [],
          },
        },
        "REGISTER",
      ),
    );
    const manifest =
      "apiVersion: 100monkeys.ai/v1\nkind: Agent\nmetadata:\n  name: example-skill\n";

    const result = await aegis_workflow({
      workflow_id: "wf-1",
      input: { manifest },
      tenant_id: "tenant-a",
    });

    expect(result.error).toBeUndefined();
    expect(terminalActivityMocks.runHostActionActivity).toHaveBeenCalledTimes(
      1,
    );
    expect(terminalActivityMocks.runHostActionActivity).toHaveBeenCalledWith({
      workflow_execution_id: "exec-123",
      action: "agent_create",
      args: { manifest },
      tenant_id: "tenant-a",
      // The step names its state, which the orchestrator's gate checks
      // against the run's manifest (AEGIS ADR-164, Update of 2026-12-16).
      state_name: "REGISTER",
    });
    expect(activityMocks.runRepositoryActionActivity).not.toHaveBeenCalled();
    expect(result.blackboard?.REGISTER).toEqual({
      status: "success",
      exit_code: 0,
      output: { result: registered },
    });
  });

  it("a workflow_create state reaches RunHostAction with its rendered request, and the registered workflow is the output", async () => {
    const registered = {
      tool: "aegis.workflow.create",
      deployed: true,
      workflow: { name: "example-flow", version: "1.0.0" },
    };
    terminalActivityMocks.runHostActionActivity.mockResolvedValue({
      result_json: JSON.stringify(registered),
      ok: true,
    });
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(
      baseDefinition(
        {
          CREATE: {
            kind: "Action",
            action: "workflow_create",
            args: { request: "{{{input.request}}}" },
            transitions: [],
          },
        },
        "CREATE",
      ),
    );
    const request = JSON.stringify({
      manifest_yaml:
        "apiVersion: 100monkeys.ai/v1\nkind: Workflow\nmetadata:\n  name: example-flow\n",
      judge_agents: ["9f956e86-a785-4cf8-a5e9-65cac5949930"],
    });

    const result = await aegis_workflow({
      workflow_id: "wf-1",
      input: { request },
      tenant_id: "tenant-a",
    });

    expect(result.error).toBeUndefined();
    expect(terminalActivityMocks.runHostActionActivity).toHaveBeenCalledTimes(
      1,
    );
    expect(terminalActivityMocks.runHostActionActivity).toHaveBeenCalledWith({
      workflow_execution_id: "exec-123",
      action: "workflow_create",
      args: { request },
      tenant_id: "tenant-a",
      // The step names its state, which the orchestrator's gate checks
      // against the run's manifest (AEGIS ADR-164, Update of 2026-12-16).
      state_name: "CREATE",
    });
    expect(result.blackboard?.CREATE).toEqual({
      status: "success",
      exit_code: 0,
      output: { result: registered },
    });
  });

  /** A one-state run of a host_state_apply named APPLY, failing to REFUSED. */
  function applyDefinition() {
    return baseDefinition(
      {
        APPLY: {
          kind: "Action",
          action: "host_state_apply",
          args: {
            name: "temporal-worker-pod",
            vars: '{"image_tag": "{{input.image_tag}}"}',
          },
          transitions: [
            { condition: "on_success", target: "COMPLETE" },
            { condition: "on_failure", target: "REFUSED" },
          ],
        },
        COMPLETE: {
          kind: "Action",
          action: "update_blackboard",
          args: { outcome: "applied" },
          transitions: [],
        },
        REFUSED: {
          kind: "Action",
          action: "update_blackboard",
          args: { outcome: "{{{APPLY.output.sentence}}}" },
          transitions: [],
        },
      },
      "APPLY",
    );
  }

  const applied = {
    result_json: JSON.stringify({
      name: "temporal-worker-pod",
      failed_hosts: 0,
    }),
    ok: true,
  };

  function placementRefused(host: string) {
    const sentence = `host state temporal-worker-pod targets ${host}, the host of the node running this step; a step that rolls a host is never run from that host: run it from another member`;
    return {
      result_json: JSON.stringify({ placement_refused: { sentence } }),
      ok: false,
      sentence,
    };
  }

  it("a host action's activity heartbeats, has its own limit apart from any approval wait, and is tried once", async () => {
    terminalActivityMocks.runHostActionActivity.mockResolvedValue(applied);
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(applyDefinition());
    vi.mocked(proxyActivities).mockClear();

    await aegis_workflow({
      workflow_id: "wf-1",
      input: { image_tag: "sha-535a555" },
      tenant_id: "tenant-a",
    });

    expect(proxyActivities).toHaveBeenCalledWith({
      startToCloseTimeout: "2 hours",
      heartbeatTimeout: "1 minute",
      retry: { maximumAttempts: 1 },
    });
  });

  it("a host action refused for placement is placed again, and the next attempt's answer is the state's (ADR-157 D6)", async () => {
    terminalActivityMocks.runHostActionActivity
      .mockResolvedValueOnce(placementRefused("fleet-node-1"))
      .mockResolvedValueOnce(applied);
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(applyDefinition());
    sleepMock.mockClear();

    const result = await aegis_workflow({
      workflow_id: "wf-1",
      input: { image_tag: "sha-535a555" },
      tenant_id: "tenant-a",
    });

    expect(result.final_state).toBe("COMPLETE");
    expect(terminalActivityMocks.runHostActionActivity).toHaveBeenCalledTimes(
      2,
    );
    for (const call of terminalActivityMocks.runHostActionActivity.mock.calls) {
      expect(call[0]).toEqual({
        workflow_execution_id: "exec-123",
        action: "host_state_apply",
        args: {
          name: "temporal-worker-pod",
          vars: '{"image_tag": "sha-535a555"}',
        },
        state_name: "APPLY",
        tenant_id: "tenant-a",
      });
    }
    expect(sleepMock).toHaveBeenCalledTimes(1);
    expect(result.blackboard?.APPLY).toEqual({
      status: "success",
      exit_code: 0,
      output: { result: { name: "temporal-worker-pod", failed_hosts: 0 } },
    });
  });

  it("a host action refused for placement on every attempt fails its state with the D6 reason", async () => {
    terminalActivityMocks.runHostActionActivity.mockResolvedValue(
      placementRefused("fleet-node-1"),
    );
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(applyDefinition());

    const result = await aegis_workflow({
      workflow_id: "wf-1",
      input: { image_tag: "sha-535a555" },
      tenant_id: "tenant-a",
    });

    expect(result.final_state).toBe("REFUSED");
    expect(terminalActivityMocks.runHostActionActivity).toHaveBeenCalledTimes(
      6,
    );
    const outcome = String(result.blackboard?.outcome);
    expect(outcome).toContain("6 attempts");
    expect(outcome).toContain("no worker off its targets");
    expect(outcome).toContain("fleet-node-1");
  });

  it("a gated host action's approval is waited for by its own activity, and the outcome is the state's", async () => {
    terminalActivityMocks.runHostActionActivity.mockResolvedValue({
      result_json: JSON.stringify({
        approval_pending: {
          approval_id: "6392b8fc-e7e8-43e8-acb7-f11f60659cf0",
          tool: "aegis.host_state.apply",
        },
      }),
      ok: false,
      sentence: "aegis.host_state.apply waits for the run's person",
    });
    activityMocks.awaitHostActionApprovalActivity.mockResolvedValue(applied);
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(applyDefinition());
    vi.mocked(proxyActivities).mockClear();

    const result = await aegis_workflow({
      workflow_id: "wf-1",
      input: { image_tag: "sha-535a555" },
      tenant_id: "tenant-a",
    });

    expect(result.final_state).toBe("COMPLETE");
    expect(terminalActivityMocks.runHostActionActivity).toHaveBeenCalledTimes(
      1,
    );
    expect(activityMocks.awaitHostActionApprovalActivity).toHaveBeenCalledWith({
      workflow_execution_id: "exec-123",
      approval_id: "6392b8fc-e7e8-43e8-acb7-f11f60659cf0",
      tenant_id: "tenant-a",
    });
    // The wait has its own limit, beyond the gate's 72 hours, and heartbeats,
    // so a replaced worker's wait resumes on another worker.
    expect(proxyActivities).toHaveBeenCalledWith({
      startToCloseTimeout: "73 hours",
      heartbeatTimeout: "1 minute",
      retry: { maximumAttempts: 10 },
    });
    expect(result.blackboard?.APPLY).toEqual({
      status: "success",
      exit_code: 0,
      output: { result: { name: "temporal-worker-pod", failed_hosts: 0 } },
    });
  });

  // Carbon Forge ADR-0217 D3.9: a state that names a deploy environment
  // starts once its run has entered it.
  describe("a state in a deploy environment", () => {
    const REVIEW = "6392b8fc-e7e8-43e8-acb7-f11f60659cf0";
    const entered = {
      result_json: JSON.stringify({ environment: "production" }),
      ok: true,
    };
    const awaitingReview = {
      result_json: JSON.stringify({
        approval_pending: {
          approval_id: REVIEW,
          tool: "aegis.environment.enter",
        },
      }),
      ok: false,
      sentence: "aegis.environment.enter waits",
    };
    const waiting = (seconds: number) => ({
      result_json: JSON.stringify({ wait_seconds: seconds }),
      ok: false,
    });

    function deployDefinition(environment?: string) {
      return { ...deployStates(environment), timeout: "288000s" };
    }

    function deployStates(environment?: string) {
      return baseDefinition(
        {
          DEPLOY: {
            kind: "ContainerRun",
            container_run_name: "deploy",
            container_run_image: "alpine:3.20",
            container_run_command: ["true"],
            ...(environment ? { environment } : {}),
            transitions: [
              { condition: "on_success", target: "COMPLETE" },
              { condition: "on_failure", target: "REFUSED" },
            ],
          },
          COMPLETE: {
            kind: "Action",
            action: "update_blackboard",
            args: { outcome: "deployed" },
            transitions: [],
          },
          REFUSED: {
            kind: "Action",
            action: "update_blackboard",
            args: { outcome: "{{{DEPLOY.output.sentence}}}" },
            transitions: [],
          },
        },
        "DEPLOY",
      );
    }

    const run = () =>
      aegis_workflow({ workflow_id: "wf-1", input: {}, tenant_id: "tenant-a" });

    beforeEach(() => {
      sleepMock.mockClear();
      activityMocks.executeContainerRunActivity.mockResolvedValue({
        exit_code: 0,
        stdout: "",
        stderr: "",
        duration_ms: 1,
        attempts: 1,
      });
    });

    it("waits for its review and then its timer, asking again after each, and only then runs", async () => {
      activityMocks.fetchWorkflowDefinition.mockResolvedValue(
        deployDefinition("production"),
      );
      activityMocks.awaitHostActionApprovalActivity.mockResolvedValue(entered);
      const before = Date.now();
      activityMocks.runHostActionActivity
        .mockResolvedValueOnce(waiting(5))
        .mockResolvedValueOnce(awaitingReview)
        .mockResolvedValueOnce(waiting(600))
        .mockImplementationOnce(async () => {
          expect(
            activityMocks.executeContainerRunActivity,
          ).not.toHaveBeenCalled();
          return entered;
        });

      const result = await run();

      expect(result.final_state).toBe("COMPLETE");
      expect(activityMocks.runHostActionActivity).toHaveBeenCalledTimes(4);
      for (const call of activityMocks.runHostActionActivity.mock.calls) {
        expect(call[0]).toEqual({
          workflow_execution_id: "exec-123",
          action: "environment_enter",
          args: { run_ends_at: expect.any(String) },
          state_name: "DEPLOY",
          tenant_id: "tenant-a",
        });
        // The end the run's own timer holds it to, the same at every ask: the
        // orchestrator refuses a wait that would outlast it.
        const endsAt = Date.parse(call[0].args.run_ends_at);
        expect(endsAt).toBeGreaterThanOrEqual(before + 80 * 3_600_000);
        expect(endsAt).toBeLessThanOrEqual(Date.now() + 80 * 3_600_000);
        expect(call[0].args).toEqual(
          activityMocks.runHostActionActivity.mock.calls[0][0].args,
        );
      }
      expect(
        activityMocks.awaitHostActionApprovalActivity,
      ).toHaveBeenCalledWith({
        workflow_execution_id: "exec-123",
        approval_id: REVIEW,
        tenant_id: "tenant-a",
      });
      expect(sleepMock.mock.calls).toEqual([[5_000], [600_000]]);
      expect(activityMocks.executeContainerRunActivity).toHaveBeenCalledTimes(
        1,
      );
    });

    it("runs nothing when it is refused, and on_failure takes the sentence", async () => {
      activityMocks.fetchWorkflowDefinition.mockResolvedValue(
        deployDefinition("production"),
      );
      activityMocks.runHostActionActivity.mockResolvedValue({
        result_json: "null",
        ok: false,
        sentence: 'This workspace has no active environment "production".',
      });

      const result = await run();

      expect(result.final_state).toBe("REFUSED");
      expect(String(result.blackboard?.outcome)).toContain(
        "no active environment",
      );
      expect(activityMocks.executeContainerRunActivity).not.toHaveBeenCalled();
    });

    it("asks nothing for a state that names none", async () => {
      activityMocks.fetchWorkflowDefinition.mockResolvedValue(
        deployDefinition(),
      );

      const result = await run();

      expect(result.final_state).toBe("COMPLETE");
      expect(activityMocks.runHostActionActivity).not.toHaveBeenCalled();
    });
  });

  it("a host action whose worker stopped heartbeating fails its state at once with the reason, and on_failure takes it", async () => {
    const lost = Object.assign(new Error("Activity task failed"), {
      cause: Object.assign(new Error("activity Heartbeat timeout"), {
        name: "TimeoutFailure",
      }),
    });
    terminalActivityMocks.runHostActionActivity.mockRejectedValue(lost);
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(applyDefinition());

    const result = await aegis_workflow({
      workflow_id: "wf-1",
      input: { image_tag: "sha-535a555" },
      tenant_id: "tenant-a",
    });

    expect(result.error).toBeUndefined();
    expect(result.final_state).toBe("REFUSED");
    const outcome = String(result.blackboard?.outcome);
    expect(outcome).toContain("stopped heartbeating");
    expect(outcome).toContain("activity Heartbeat timeout");
  });

  it("an unknown action fails the state with a sentence naming the actions, and nothing runs", async () => {
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(
      baseDefinition(
        {
          STEP: {
            kind: "Action",
            action: "repository_push",
            args: {},
            transitions: [],
          },
        },
        "STEP",
      ),
    );

    const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

    expect(result.status).toBe("failed");
    expect(result.final_state).toBe("STEP");
    expect(result.error).toBe(
      "unknown action 'repository_push'; the actions are update_blackboard, repository_diff, repository_commit, repository_land, tree_diff, tree_write, drift_report, tree_land, tree_cut, archive_render, archive_push, archive_deploy_wait, alert_raise, alert_resolve, alert_heartbeat, image_generate, host_state_plan, host_state_apply, edge_fleet_invoke, edge_daemon_release, http_check, tool_call, provider_state_plan, provider_state_apply, agent_create, workflow_create",
    );
    expect(activityMocks.runRepositoryActionActivity).not.toHaveBeenCalled();
    expect(activityMocks.runImageGenerateActivity).not.toHaveBeenCalled();
    expect(result.blackboard?.STEP).toBeUndefined();
  });

  // `image_generate` runs through the orchestrator's RunImageGenerate: the
  // rendered args go to the run's volume, and the answer's files are the
  // state's output.
  const generatedFile = {
    volume_id: "vol-run-1",
    path: "generated/1.png",
    content_type: "image/png",
    size_bytes: 897323,
  };

  it("'image_generate' sends the rendered prompt, alias, size, count and path for the run, and records the answer's files", async () => {
    activityMocks.runImageGenerateActivity.mockResolvedValue({
      files: [generatedFile],
    });
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(
      baseDefinition(
        {
          DRAW: {
            kind: "Action",
            action: "image_generate",
            args: {
              prompt: "a monkey reading {{input.book}}",
              alias: "{{input.alias}}",
              size: "1024x1024",
              count: "{{input.count}}",
              path: "covers/{{input.book}}/",
            },
            transitions: [{ condition: "on_success", target: "COMPLETE" }],
          },
          COMPLETE: {
            kind: "Action",
            action: "update_blackboard",
            args: { first: "{{DRAW.output.files.[0].path}}" },
            transitions: [],
          },
        },
        "DRAW",
      ),
    );

    const result = await aegis_workflow({
      workflow_id: "wf-1",
      input: { book: "walden", alias: "image", count: "2" },
      tenant_id: "tenant-a",
    });

    expect(activityMocks.runRepositoryActionActivity).not.toHaveBeenCalled();
    expect(activityMocks.runImageGenerateActivity).toHaveBeenCalledTimes(1);
    expect(activityMocks.runImageGenerateActivity.mock.calls[0][0]).toEqual({
      workflow_execution_id: "exec-123",
      prompt: "a monkey reading walden",
      alias: "image",
      size: "1024x1024",
      count: "2",
      path: "covers/walden/",
      tenant_id: "tenant-a",
    });
    expect(result.status).toBe("completed");
    expect(result.blackboard?.DRAW).toEqual({
      status: "success",
      exit_code: 0,
      output: { files: [generatedFile] },
    });
    expect(result.blackboard?.first).toBe("generated/1.png");
  });

  it("'image_generate' sends only the arguments the state names, and none rendered empty", async () => {
    activityMocks.runImageGenerateActivity.mockResolvedValue({
      files: [generatedFile],
    });
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(
      baseDefinition(
        {
          DRAW: {
            kind: "Action",
            action: "image_generate",
            args: {
              prompt: "a monkey",
              size: "{{#if input.size}}{{input.size}}{{/if}}",
            },
            transitions: [],
          },
        },
        "DRAW",
      ),
    );

    await aegis_workflow({ workflow_id: "wf-1", input: {} });

    // The definition's tenant is the run's when the input names none.
    expect(activityMocks.runImageGenerateActivity.mock.calls[0][0]).toEqual({
      workflow_execution_id: "exec-123",
      prompt: "a monkey",
      tenant_id: "local",
    });
  });

  it("an image answer's sentence fails the state with that sentence, and on_failure takes it", async () => {
    const sentence = "this node has no image generation model";
    activityMocks.runImageGenerateActivity.mockResolvedValue({
      files: [],
      sentence,
    });
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(
      baseDefinition(
        {
          DRAW: {
            kind: "Action",
            action: "image_generate",
            args: { prompt: "a monkey" },
            transitions: [
              { condition: "on_success", target: "COMPLETE" },
              { condition: "on_failure", target: "REFUSED" },
            ],
          },
          COMPLETE: {
            kind: "Action",
            action: "update_blackboard",
            args: { outcome: "drawn" },
            transitions: [],
          },
          REFUSED: {
            kind: "Action",
            action: "update_blackboard",
            args: { outcome: "{{{DRAW.output.sentence}}}" },
            transitions: [],
          },
        },
        "DRAW",
      ),
    );

    const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

    expect(result.final_state).toBe("REFUSED");
    expect(result.blackboard?.DRAW).toEqual({
      status: "failed",
      exit_code: 1,
      error: sentence,
      output: { files: [], sentence },
    });
    expect(result.blackboard?.outcome).toBe(sentence);
  });

  it.each([
    ["no prompt", undefined],
    ["an empty prompt", { prompt: "" }],
    [
      "a prompt that renders empty",
      { prompt: "{{#if input.nothing}}x{{/if}}" },
    ],
    ["a prompt of spaces", { prompt: "   " }],
  ])(
    "'image_generate' with %s fails the state before any call",
    async (_form, args) => {
      activityMocks.fetchWorkflowDefinition.mockResolvedValue(
        baseDefinition(
          {
            DRAW: {
              kind: "Action",
              action: "image_generate",
              ...(args === undefined ? {} : { args }),
              transitions: [],
            },
          },
          "DRAW",
        ),
      );

      const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

      expect(result.status).toBe("failed");
      expect(result.final_state).toBe("DRAW");
      expect(result.error).toBe("'prompt' is required: what the image shows");
      expect(activityMocks.runImageGenerateActivity).not.toHaveBeenCalled();
      expect(result.blackboard?.DRAW).toBeUndefined();
    },
  );
});

// A System state runs a shell command only. One whose rendered command is an
// action's name is refused before any process starts, and never reaches a
// shell or the orchestrator's repository action.

// Execution eea94d78 (2026-12-19): an attempt of the run's first
// publishEventActivity that never finished held the run for the shared
// ten-minute start-to-close before Temporal could retry it (five more runs
// on 2026-12-18 waited out all ten minutes). A publish's own deadline is
// 30 s, so its attempt is given a minute: a lost or stuck attempt is
// retried in about a minute, not ten.
//
// Execution daee1f83 (2026-12-31): the orchestrator was slow for a minute,
// which three attempts do not outlast, and a run that has lost an event fails.
// So the attempts are bounded by time and not by number, and that time also
// bounds the wait for a worker that takes the activity.
describe("publishEventActivity's activity options", () => {
  it("bounds an attempt at one minute, and all of them by time, not by number", () => {
    const reads = activityProxyReads.filter(
      (read) => read.activity === "publishEventActivity",
    );
    expect(reads.length, "publishEventActivity is never taken").toBeGreaterThan(
      0,
    );
    for (const { options } of reads) {
      expect(
        options,
        `publishEventActivity is taken from a proxy with ${JSON.stringify(options)}`,
      ).toEqual({
        startToCloseTimeout: "1 minute",
        scheduleToCloseTimeout: "15 minutes",
        retry: { initialInterval: "1 second", maximumInterval: "30 seconds" },
      });
    }
  });
});

// ADR-015, Update of 2026-12-19: "Yes, enforce a state's timeout." A declared
// timeout bounds every kind exactly; an omitted one is the larger of 3600 s
// and the step's own limit. A step at its bound is cancelled and fails with
// "State <NAME> timed out after <N> s", so on_failure takes it, or the run
// fails.
describe("a state's timeout bounds its step", () => {
  let now = 0;
  let nowSpy: { mockRestore(): void } | undefined;

  /** Lets the step run until it waits, then moves the clock to the bound. */
  async function conditionAtBound(
    predicate: () => boolean,
    timeout?: number | string,
  ): Promise<boolean> {
    for (let i = 0; i < 50; i++) {
      if (predicate()) return true;
      await Promise.resolve();
    }
    if (predicate()) return true;
    if (typeof timeout === "number") now += timeout;
    return false;
  }

  beforeEach(() => {
    for (const fn of Object.values(activityMocks)) fn.mockReset();
    for (const fn of Object.values(terminalActivityMocks)) fn.mockReset();
    vi.mocked(proxyActivities).mockClear();
    agentRunLimitSecondsMock.mockReset();
    agentRunLimitSecondsMock.mockResolvedValue(1800);
    activityMocks.publishEventActivity.mockResolvedValue(undefined);
    scopeCancels.length = 0;
    activityProxyReads.length = 0;
    now = 1_000_000;
    nowSpy = vi.spyOn(Date, "now").mockImplementation(() => now);
    vi.mocked(condition).mockImplementation(conditionAtBound);
  });

  afterEach(() => {
    nowSpy?.mockRestore();
    vi.mocked(condition).mockImplementation(async (predicate) => predicate());
  });

  const hang = () => new Promise<never>(() => {});

  function agentDefinition(extra: Record<string, unknown>, onFailure: boolean) {
    return baseDefinition(
      {
        WORK: {
          kind: "Agent",
          agent: "slow-agent",
          input: "go",
          ...extra,
          transitions: onFailure
            ? [
                { condition: "on_success", target: "DONE" },
                { condition: "on_failure", target: "RECOVER" },
              ]
            : [{ condition: "on_success", target: "DONE" }],
        },
        DONE: { kind: "Action", action: "update_blackboard", transitions: [] },
        RECOVER: {
          kind: "Action",
          action: "update_blackboard",
          transitions: [],
        },
      } as TemporalWorkflowDefinition["states"],
      "WORK",
    );
  }

  it("cancels an Agent step at its declared timeout and takes on_failure", async () => {
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(
      agentDefinition({ timeout: "120s" }, true),
    );
    activityMocks.executeAgentActivity.mockImplementation(hang);

    const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

    expect(scopeCancels).toHaveLength(1);
    expect(result.status).toBe("completed");
    expect(result.final_state).toBe("RECOVER");
    expect(result.blackboard?.WORK).toEqual({
      status: "failed",
      error: "State WORK timed out after 120 s",
      timed_out: true,
    });
  });

  /** One ImageBuild state of 900 s, whose build answers through `built`. */
  function slowBuild(): { built: () => void } {
    activityMocks.chooseBuildHostActivity.mockResolvedValue({
      task_queue: "aegis-agents@node-1",
    });
    const build = { built: () => {} };
    activityMocks.runImageBuildActivity.mockReturnValue(
      new Promise((resolve) => {
        build.built = () =>
          resolve({
            outcome: "built",
            image: "registry.example/app@sha256:1",
            node_id: "node-1",
            duration_ms: 61000,
            log: "",
          });
      }),
    );
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(
      baseDefinition(
        {
          APP_IMAGE: {
            kind: "ImageBuild",
            timeout: "900s",
            image_build: {
              name: "app",
              source: { tree: "repos/app", revision: "1" },
              context: ".",
              file: "Dockerfile",
              platforms: ["linux/amd64"],
              build_args: {},
              destination: "app",
            },
            transitions: [{ condition: "on_success", target: "DONE" }],
          },
          DONE: {
            kind: "Action",
            action: "update_blackboard",
            transitions: [],
          },
        } as TemporalWorkflowDefinition["states"],
        "APP_IMAGE",
      ),
    );
    return build;
  }

  // The build itself is held to 900 s by the orchestrator; its wait for
  // another build on the host is not its own time (DEC-174 CLAUSE-12).
  it("lets an ImageBuild state wait past its timeout for another build", async () => {
    const build = slowBuild();
    const answered = now + 2 * 3600 * 1000;
    vi.mocked(condition).mockImplementation(async (predicate, timeout) => {
      for (let i = 0; i < 50; i++) {
        if (predicate()) return true;
        await Promise.resolve();
      }
      if (typeof timeout === "number" && now + timeout < answered) {
        now += timeout;
        return false;
      }
      now = answered;
      build.built();
      for (let i = 0; i < 50; i++) {
        if (predicate()) return true;
        await Promise.resolve();
      }
      return predicate();
    });

    const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

    expect(result.error).toBeUndefined();
    expect(scopeCancels).toHaveLength(0);
    expect(result.final_state).toBe("DONE");
  });

  it("ends an ImageBuild state that is never answered after its timeout and the longest wait", async () => {
    slowBuild();

    const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

    expect(scopeCancels).toHaveLength(1);
    // 900 s, six hours and 60 s.
    expect(result.error).toBe("State APP_IMAGE timed out after 22560 s");
  });

  it("fails the run when the timed-out state declares no on_failure", async () => {
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(
      agentDefinition({ timeout: "120s" }, false),
    );
    activityMocks.executeAgentActivity.mockImplementation(hang);

    const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

    expect(result.status).toBe("failed");
    expect(result.error).toBe("State WORK timed out after 120 s");
    expect(activityMocks.publishEventActivity).toHaveBeenCalledWith(
      expect.objectContaining({ event_type: "WorkflowExecutionFailed" }),
    );
  });

  it("does not cut a step that ends within its declared timeout", async () => {
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(
      agentDefinition({ timeout: "120s" }, true),
    );
    activityMocks.executeAgentActivity.mockResolvedValue({
      status: "completed",
      output: "done",
    });

    const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

    expect(scopeCancels).toHaveLength(0);
    expect(result.final_state).toBe("DONE");
  });

  it.each([
    [
      "an agent limit of 1800 s and one iteration, a bound of 3600 s",
      1800,
      1,
      3600,
    ],
    [
      "an agent limit of 7200 s and one iteration, a bound of 7260 s",
      7200,
      1,
      7260,
    ],
    [
      "an agent limit of 2445 s and up to 3 iterations, a bound of 7515 s",
      2445,
      3,
      7515,
    ],
  ])(
    "gives an Agent state with no timeout and %s",
    async (_case, limit, iterations, bound) => {
      agentRunLimitSecondsMock.mockResolvedValue(limit);
      activityMocks.fetchWorkflowDefinition.mockResolvedValue(
        agentDefinition({ max_iterations: iterations }, false),
      );
      activityMocks.executeAgentActivity.mockImplementation(hang);

      const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

      expect(result.error).toBe(`State WORK timed out after ${bound} s`);
    },
  );

  it("keeps a declared timeout longer than the agent's own limit as the outer bound", async () => {
    agentRunLimitSecondsMock.mockResolvedValue(600);
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(
      agentDefinition({ timeout: "300s", max_iterations: 1 }, false),
    );
    activityMocks.executeAgentActivity.mockImplementation(hang);

    const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

    // The declared 300 s is enforced exactly, inside the agent's 660 s.
    expect(result.error).toBe("State WORK timed out after 300 s");
    expect(proxyActivities).toHaveBeenCalledWith(
      expect.objectContaining({ startToCloseTimeout: "660 seconds" }),
    );
  });

  function containerDefinition(extra: Record<string, unknown>) {
    return baseDefinition(
      {
        BUILD: {
          kind: "ContainerRun",
          container_run_image: "alpine",
          container_run_command: ["true"],
          ...extra,
          transitions: [],
        },
      } as TemporalWorkflowDefinition["states"],
      "BUILD",
    );
  }

  it.each([
    [
      "no timeout and resources.timeout 30m",
      {},
      "30m",
      "1800s",
      "3660 seconds",
    ],
    [
      "no timeout and resources.timeout 1h 30m",
      {},
      "1h 30m",
      "5400s",
      "5520 seconds",
    ],
    [
      "no timeout and no resources.timeout",
      {},
      undefined,
      "3600s",
      "3660 seconds",
    ],
    [
      "timeout 600s and resources.timeout 30m",
      { timeout: "600s" },
      "30m",
      "600s",
      "660 seconds",
    ],
    [
      "timeout 7200s and resources.timeout 30m",
      { timeout: "7200s" },
      "30m",
      "1800s",
      "7260 seconds",
    ],
  ])(
    "runs a ContainerRun state with %s within its bound",
    async (_case, extra, resourceTimeout, sent, startToClose) => {
      activityMocks.fetchWorkflowDefinition.mockResolvedValue(
        containerDefinition({
          ...extra,
          ...(resourceTimeout === undefined
            ? {}
            : { container_run_resources: { timeout: resourceTimeout } }),
        }),
      );
      activityMocks.executeContainerRunActivity.mockResolvedValue({
        exit_code: 0,
        stdout: "",
        stderr: "",
        duration_ms: 1,
        attempts: 1,
      });

      const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

      expect(result.status).toBe("completed");
      expect(activityMocks.executeContainerRunActivity).toHaveBeenCalledWith(
        expect.objectContaining({
          resources: expect.objectContaining({ timeout: sent }),
        }),
      );
      expect(
        activityProxyReads.find(
          (r) =>
            r.activity === "executeContainerRunActivity" &&
            (r.options as { startToCloseTimeout?: string })
              ?.startToCloseTimeout === startToClose,
        ),
      ).toBeDefined();
    },
  );

  it("notices within a minute that the worker of a container step is gone", async () => {
    const ok = { exit_code: 0, stdout: "", stderr: "", duration_ms: 1 };
    activityMocks.executeContainerRunActivity.mockResolvedValue({
      ...ok,
      attempts: 1,
    });
    activityMocks.executeParallelContainerRunActivity.mockResolvedValue({
      results: [{ name: "lint", ...ok }],
      all_succeeded: true,
      any_succeeded: true,
    });
    const limitOf = (activity: string) =>
      activityProxyReads
        .filter((read) => read.activity === activity)
        .map(
          (read) =>
            (read.options as { heartbeatTimeout?: string }).heartbeatTimeout,
        );

    activityMocks.fetchWorkflowDefinition.mockResolvedValue(
      containerDefinition({}),
    );
    await aegis_workflow({ workflow_id: "wf-1", input: {} });
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(
      baseDefinition(
        {
          TEST: {
            kind: "ParallelContainerRun",
            parallel_container_steps: [
              { name: "lint", image: "node:24", command: ["true"] },
            ],
            transitions: [],
          },
        } as TemporalWorkflowDefinition["states"],
        "TEST",
      ),
    );
    await aegis_workflow({ workflow_id: "wf-1", input: {} });

    expect(limitOf("executeContainerRunActivity")).toContain("1 minute");
    expect(limitOf("executeContainerRunActivity")).not.toContain(undefined);
    expect(limitOf("executeParallelContainerRunActivity")).toContain(
      "1 minute",
    );
    expect(limitOf("executeParallelContainerRunActivity")).not.toContain(
      undefined,
    );
  });

  // AEGIS ADR-050 E17 item 7: steps that take turns need longer than one.
  it.each([
    ["all at once", 5, undefined, {}, {}, "3660 seconds"],
    ["in three rounds", 5, 2, {}, {}, "5520 seconds"],
    ["within its state's bound", 5, 2, { timeout: "600s" }, {}, "660 seconds"],
    [
      "one by one, each with artifacts",
      2,
      1,
      {},
      { artifacts: { name: "report", paths: ["/out"] } },
      "7920 seconds",
    ],
  ])(
    "gives parallel steps of 30 min the time to run %s",
    async (_case, count, max_parallel, extra, files, startToClose) => {
      const names = Array.from({ length: count }, (_, i) => `cell-${i}`);
      activityMocks.fetchWorkflowDefinition.mockResolvedValue(
        baseDefinition(
          {
            TEST: {
              kind: "ParallelContainerRun",
              parallel_container_steps: names.map((name) => ({
                name,
                image: "alpine",
                command: ["true"],
                resources: { timeout: "30m" },
                ...files,
              })),
              parallel_container_completion: "all_succeed",
              parallel_container_max_parallel: max_parallel,
              parallel_container_cancel_on_failure: true,
              ...extra,
              transitions: [],
            },
          } as TemporalWorkflowDefinition["states"],
          "TEST",
        ),
      );
      activityMocks.executeParallelContainerRunActivity.mockResolvedValue({
        results: names.map((name) => ({
          name,
          exit_code: 0,
          stdout: "",
          stderr: "",
          duration_ms: 1,
        })),
        completion: "all_succeed",
        overall_success: true,
        succeeded: count,
        failed: 0,
      });

      const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

      expect(result.status).toBe("completed");
      const sent =
        activityMocks.executeParallelContainerRunActivity.mock.calls[0][0];
      expect(sent.max_parallel).toBe(max_parallel);
      expect(sent.cancel_on_failure).toBe(true);
      expect(
        activityProxyReads
          .filter((r) => r.activity === "executeParallelContainerRunActivity")
          .map(
            (r) =>
              (r.options as { startToCloseTimeout?: string })
                .startToCloseTimeout,
          ),
      ).toEqual([startToClose]);
    },
  );

  // zaru ITEM-823: a step's cache is put in before it starts and read out
  // after it ended, and its artifacts are read and sent after it ended. That
  // is not the step's own time, which its state's bound still holds.
  describe("with a cache or artifacts", () => {
    const cache = { key: "npm-1", paths: ["/root/.npm"] };
    const artifacts = { name: "report", paths: ["/out/report"] };
    const passed = {
      exit_code: 0,
      stdout: "",
      stderr: "",
      duration_ms: 1,
      attempts: 1,
    };
    const MARK = "step-files-wait:BUILD:1";

    afterEach(() => {
      patchModel.passedBefore.clear();
      patchModel.asked = undefined;
    });

    /** A state of 600 s that runs one step, or its `steps` side by side. */
    function build(extra: Record<string, unknown>, steps?: unknown[]) {
      activityMocks.fetchWorkflowDefinition.mockResolvedValue(
        baseDefinition(
          {
            BUILD: {
              ...(steps
                ? {
                    kind: "ParallelContainerRun",
                    parallel_container_steps: steps,
                  }
                : {
                    kind: "ContainerRun",
                    container_run_image: "alpine",
                    container_run_command: ["true"],
                  }),
              timeout: "600s",
              ...extra,
              transitions: [
                { condition: "on_success", target: "DONE" },
                { condition: "on_failure", target: "RECOVER" },
              ],
            },
            DONE: {
              kind: "Action",
              action: "update_blackboard",
              transitions: [],
            },
            RECOVER: {
              kind: "Action",
              action: "update_blackboard",
              transitions: [],
            },
          } as TemporalWorkflowDefinition["states"],
          "BUILD",
        ),
      );
    }

    /** The limits the state's activity was given. */
    const limitsOf = (activity: string) =>
      activityProxyReads
        .filter((read) => read.activity === activity)
        .map(
          (read) =>
            (read.options as { startToCloseTimeout?: string })
              .startToCloseTimeout,
        );

    it.each([
      ["a cache", { cache }, "2160 seconds"],
      ["artifacts", { artifacts }, "2760 seconds"],
      ["both", { cache, artifacts }, "4260 seconds"],
    ])(
      "gives a ContainerRun state's activity more time for %s, and its step none",
      async (_case, extra, limit) => {
        build(extra);
        const began = now;
        activityMocks.executeContainerRunActivity.mockResolvedValue(passed);

        const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

        expect(result.final_state).toBe("DONE");
        expect(limitsOf("executeContainerRunActivity")).toEqual([limit]);
        const sent = activityMocks.executeContainerRunActivity.mock.calls[0][0];
        expect(sent.resources.timeout).toBe("600s");
        expect(sent.own_time_ends_at).toBe(began + 600_000);
      },
    );

    it("gives steps side by side the time of the one that needs the most", async () => {
      const step = { image: "alpine", command: ["true"] };
      build({}, [
        { ...step, name: "a", cache },
        { ...step, name: "b", artifacts },
        { ...step, name: "c" },
      ]);
      const began = now;
      activityMocks.executeParallelContainerRunActivity.mockResolvedValue({
        results: ["a", "b", "c"].map((name) => ({ name, ...passed })),
        completion: "all_succeed",
        overall_success: true,
        succeeded: 3,
        failed: 0,
      });

      const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

      expect(result.final_state).toBe("DONE");
      expect(limitsOf("executeParallelContainerRunActivity")).toEqual([
        "2760 seconds",
      ]);
      const sent =
        activityMocks.executeParallelContainerRunActivity.mock.calls[0][0];
      expect(sent.own_time_ends_at).toBe(began + 600_000);
      for (const { resources } of sent.steps) {
        expect(resources.timeout).toBe("600s");
      }
    });

    it.each([
      ["cache", { cache }, 19],
      ["artifacts", { artifacts }, 31],
    ])("waits on for a step's %s", async (_what, files, minutes) => {
      build(files);
      const answered = now + 600_000 + minutes * 60_000;
      let answer = () => {};
      activityMocks.executeContainerRunActivity.mockReturnValue(
        new Promise((resolve) => {
          answer = () => resolve(passed);
        }),
      );
      vi.mocked(condition).mockImplementation(async (predicate, timeout) => {
        for (let i = 0; i < 50; i++) {
          if (predicate()) return true;
          await Promise.resolve();
        }
        if (typeof timeout === "number" && now + timeout < answered) {
          now += timeout;
          return false;
        }
        now = answered;
        answer();
        for (let i = 0; i < 50; i++) {
          if (predicate()) return true;
          await Promise.resolve();
        }
        return predicate();
      });

      const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

      expect(scopeCancels).toHaveLength(0);
      expect(result.final_state).toBe("DONE");
    });

    it("ends the state that is never answered after that time", async () => {
      build({ cache });
      activityMocks.executeContainerRunActivity.mockImplementation(hang);

      const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

      expect(scopeCancels).toHaveLength(1);
      expect(result.final_state).toBe("RECOVER");
      expect(result.blackboard?.BUILD.error).toBe(
        "State BUILD timed out after 2100 s",
      );
    });

    it("fails a step whose own time ran out as a step cut at its bound", async () => {
      build({ cache });
      activityMocks.executeContainerRunActivity.mockRejectedValue(
        new Error("Activity task failed", {
          cause: Object.assign(
            new Error("Container step timed out after 600s"),
            { type: "ContainerStepOutOfTime" },
          ),
        }),
      );

      const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

      expect(result.final_state).toBe("RECOVER");
      expect(result.blackboard?.BUILD).toEqual({
        status: "failed",
        error: "State BUILD timed out after 600 s",
        timed_out: true,
      });
    });

    // Temporal repeats a visit made on an older worker from its history,
    // whose timer stands at the bound.
    it("repeats a visit an older worker made with the end it had", async () => {
      patchModel.passedBefore.add(MARK);
      build({ cache, artifacts });
      activityMocks.executeContainerRunActivity.mockImplementation(hang);

      const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

      expect(result.blackboard?.BUILD.error).toBe(
        "State BUILD timed out after 600 s",
      );
      expect(limitsOf("executeContainerRunActivity")).toEqual(["660 seconds"]);
      const sent = activityMocks.executeContainerRunActivity.mock.calls[0][0];
      expect(sent.own_time_ends_at).toBeUndefined();
    });

    it("holds a step that has neither as before, and leaves no mark", async () => {
      const marks: string[] = [];
      patchModel.asked = (mark) => marks.push(mark);
      build({});
      activityMocks.executeContainerRunActivity.mockImplementation(hang);

      const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

      expect(result.blackboard?.BUILD.error).toBe(
        "State BUILD timed out after 600 s",
      );
      expect(limitsOf("executeContainerRunActivity")).toEqual(["660 seconds"]);
      expect(marks).not.toContain(MARK);
      const sent = activityMocks.executeContainerRunActivity.mock.calls[0][0];
      expect(sent.own_time_ends_at).toBeUndefined();
    });
  });

  it("gives a host_state_apply step, whose approval is waited for apart, a bound past the gate's 72 hours", async () => {
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(
      baseDefinition(
        {
          APPLY: {
            kind: "Action",
            action: "host_state_apply",
            args: {},
            transitions: [],
          },
        } as TemporalWorkflowDefinition["states"],
        "APPLY",
      ),
    );
    terminalActivityMocks.runHostActionActivity.mockImplementation(hang);

    const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

    expect(result.error).toBe(`State APPLY timed out after ${75 * 3600} s`);
  });

  it("leaves a Human state to its own wait and default_response", async () => {
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(
      baseDefinition(
        {
          ASK: {
            kind: "Human",
            prompt: "ok?",
            timeout: "60s",
            default_response: "no",
            transitions: [],
          },
        } as TemporalWorkflowDefinition["states"],
        "ASK",
      ),
    );

    const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

    expect(scopeCancels).toHaveLength(0);
    expect(result.status).toBe("completed");
    expect(result.output).toEqual({ response: "no", timeout: true });
  });
});

// AEGIS ADR-015, Update of 2026-12-23 (ITEM-828): a run is bounded as a
// whole, by its workflow's `timeout` or six hours. At the bound every branch
// is cancelled, no transition takes it, and the run fails saying so.
describe("a run's timeout bounds the run", () => {
  beforeEach(() => {
    for (const fn of Object.values(activityMocks)) fn.mockReset();
    for (const fn of Object.values(terminalActivityMocks)) fn.mockReset();
    activityMocks.publishEventActivity.mockResolvedValue(undefined);
    scopeCancels.length = 0;
    runLimit.waits.length = 0;
    runLimit.reach = undefined;
    // A cancelled scope refuses the waits inside it, as Temporal's does.
    vi.mocked(condition).mockImplementation(async (predicate) => {
      if (scopeCancels.length > 0) throw new Error("Workflow cancelled");
      return predicate();
    });
  });

  afterEach(() => {
    vi.mocked(condition).mockImplementation(async (predicate) => predicate());
  });

  function step(
    name: string,
    extra: Record<string, unknown> = {},
  ): TemporalWorkflowDefinition["states"][string] {
    return {
      kind: "ContainerRun",
      container_run_name: name,
      container_run_image: "alpine:3",
      container_run_command: ["true"],
      transitions: [],
      ...extra,
    } as TemporalWorkflowDefinition["states"][string];
  }

  const exited = (exit_code: number) => ({
    exit_code,
    stdout: "",
    stderr: "",
    duration_ms: 1,
    attempts: 1,
  });

  /**
   * A step still running when the run reaches its limit. It is cut by the
   * cancellation; a run that never cancels it sees it fail instead.
   */
  async function runsPastTheLimit(): Promise<never> {
    for (let i = 0; i < 1000; i++) await Promise.resolve();
    runLimit.reach?.();
    for (let i = 0; i < 200; i++) await Promise.resolve();
    if (scopeCancels.length > 0) return new Promise<never>(() => {});
    throw new Error("the step was never cancelled");
  }

  function eventsOf(type: string): any[] {
    return activityMocks.publishEventActivity.mock.calls
      .map((call) => call[0])
      .filter((event) => event.event_type === type);
  }

  it.each([
    ["six hours when the workflow sets none", undefined, 21_600_000],
    ["a declared 2h", "2h", 7_200_000],
    ["a declared 273600s, longer than the default", "273600s", 273_600_000],
  ])("gives a run %s", async (_case, timeout, expected) => {
    activityMocks.fetchWorkflowDefinition.mockResolvedValue({
      ...baseDefinition({ A: step("A") }, "A"),
      ...(timeout === undefined ? {} : { timeout }),
    });
    activityMocks.executeContainerRunActivity.mockResolvedValue(exited(0));

    const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

    expect(runLimit.waits).toEqual([expected]);
    expect(result.status).toBe("completed");
    expect(scopeCancels).toHaveLength(0);
  });

  // A run begun on a worker that had no such bound has no timer for it in
  // its history, and a replay that asked for one would stop the run where it
  // stands. Such a run keeps no limit; every run begun since has it.
  it("starts no timer in a run that began before the bound existed", async () => {
    patchModel.passedBefore.add("run-limit");
    try {
      activityMocks.fetchWorkflowDefinition.mockResolvedValue({
        ...baseDefinition({ A: step("A") }, "A"),
        timeout: "2h",
      });
      activityMocks.executeContainerRunActivity.mockResolvedValue(exited(0));

      const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

      expect(runLimit.waits).toEqual([]);
      expect(result.status).toBe("completed");
    } finally {
      patchModel.passedBefore.delete("run-limit");
    }
  });

  it("cancels the run at its limit and fails it, past the state's on_failure", async () => {
    activityMocks.fetchWorkflowDefinition.mockResolvedValue({
      ...baseDefinition(
        {
          WORK: step("WORK", {
            transitions: [
              { condition: "on_success", target: "DONE" },
              { condition: "on_failure", target: "RECOVER" },
            ],
          }),
          DONE: step("DONE"),
          RECOVER: step("RECOVER"),
        },
        "WORK",
      ),
      timeout: "2h",
    });
    activityMocks.executeContainerRunActivity.mockImplementation(
      async (params: { name: string }) =>
        params.name === "WORK" ? runsPastTheLimit() : exited(0),
    );

    const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

    expect(scopeCancels).toHaveLength(1);
    expect(result.status).toBe("failed");
    expect(result.error).toBe("Run timed out after 7200 s");
    const failed = eventsOf("WorkflowExecutionFailed");
    expect(failed).toHaveLength(1);
    expect(failed[0].error).toBe("Run timed out after 7200 s");
    expect(
      eventsOf("WorkflowStateEntered").map((event) => event.state_name),
    ).toEqual(["WORK"]);
    expect(eventsOf("WorkflowExecutionCompleted")).toHaveLength(0);
  });

  it("destroys the run's ephemeral workspace when the limit is reached", async () => {
    activityMocks.fetchWorkflowDefinition.mockResolvedValue({
      ...baseDefinition({ WORK: step("WORK") }, "WORK"),
      spec_storage: { workspace: { storage_class: "ephemeral" } },
    });
    activityMocks.createEphemeralWorkspaceActivity.mockResolvedValue({
      volume_id: "vol-1",
      remote_path: "/vol-1",
    });
    activityMocks.destroyWorkspaceVolumeActivity.mockResolvedValue(undefined);
    activityMocks.executeContainerRunActivity.mockImplementation(
      runsPastTheLimit,
    );

    const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

    expect(result.error).toBe("Run timed out after 21600 s");
    expect(activityMocks.destroyWorkspaceVolumeActivity).toHaveBeenCalledTimes(
      1,
    );
  });

  it("keeps the reason of a branch that had already failed the run", async () => {
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(
      baseDefinition(
        {
          A: step("A"),
          LINT: step("LINT", { needs: ["A"] }),
          TEST: step("TEST", { needs: ["A"] }),
        },
        "A",
      ),
    );
    activityMocks.executeContainerRunActivity.mockImplementation(
      async (params: { name: string }) => {
        if (params.name === "TEST") return runsPastTheLimit();
        return exited(params.name === "LINT" ? 1 : 0);
      },
    );

    const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

    expect(result.status).toBe("failed");
    expect(result.error).toContain("state 'LINT' failed");
    expect(result.error).toContain("; Run timed out after 21600 s");
    expect(eventsOf("WorkflowExecutionFailed")).toHaveLength(1);
  });

  it("leaves a run that ended inside its limit as it ended", async () => {
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(
      baseDefinition({ A: step("A") }, "A"),
    );
    activityMocks.executeContainerRunActivity.mockResolvedValue(exited(0));

    const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });
    expect(runLimit.reach).toBeDefined();
    runLimit.reach?.();
    for (let i = 0; i < 50; i++) await Promise.resolve();

    expect(result.status).toBe("completed");
    expect(scopeCancels).toHaveLength(0);
    expect(eventsOf("WorkflowExecutionFailed")).toHaveLength(0);
  });
});

// AEGIS ADR-015, Update of 2026-12-19 (`needs`): a state that names `needs`
// starts once every state it needs has succeeded, concurrently with the
// other ready states; a failure no transition takes holds back its
// dependants and fails the run naming both.
describe("aegis_workflow needs: fan-out and fan-in", () => {
  beforeEach(() => {
    for (const fn of Object.values(activityMocks)) {
      fn.mockReset();
    }
    for (const fn of Object.values(terminalActivityMocks)) {
      fn.mockReset();
    }
    activityMocks.publishEventActivity.mockResolvedValue(undefined);
  });

  function step(
    name: string,
    needs?: string[],
  ): TemporalWorkflowDefinition["states"][string] {
    return {
      kind: "ContainerRun",
      container_run_name: name,
      container_run_image: "alpine:3",
      container_run_command: ["true"],
      ...(needs ? { needs } : {}),
      transitions: [],
    };
  }

  /** Lets every other ready promise of the run move before this one ends. */
  async function yieldTurns(): Promise<void> {
    for (let i = 0; i < 200; i++) await Promise.resolve();
  }

  /** Records each step's start and end; `exit` names the steps that exit 1. */
  function recordSteps(exit: Record<string, number> = {}) {
    const log: string[] = [];
    const running = new Set<string>();
    const overlaps: Array<[string, string[]]> = [];
    activityMocks.executeContainerRunActivity.mockImplementation(
      async (params: { name: string }) => {
        log.push(`start ${params.name}`);
        running.add(params.name);
        await yieldTurns();
        overlaps.push([
          params.name,
          [...running].filter((other) => other !== params.name),
        ]);
        running.delete(params.name);
        log.push(`end ${params.name}`);
        const code = exit[params.name] ?? 0;
        return {
          exit_code: code,
          stdout: "",
          stderr: code === 0 ? "" : `${params.name} failed`,
          duration_ms: 1,
          attempts: 1,
        };
      },
    );
    return { log, overlaps };
  }

  function eventsOf(type: string): any[] {
    return activityMocks.publishEventActivity.mock.calls
      .map((call) => call[0])
      .filter((event) => event.event_type === type);
  }

  const DIAMOND = {
    A: step("A"),
    B: step("B", ["A"]),
    C: step("C", ["A"]),
    D: step("D", ["B", "C"]),
  };

  it("starts B and C together after A, and D only after both", async () => {
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(
      baseDefinition(DIAMOND, "A"),
    );
    const { log, overlaps } = recordSteps();

    const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

    expect(result.status).toBe("completed");
    expect(log.indexOf("end A")).toBeLessThan(log.indexOf("start B"));
    expect(log.indexOf("end A")).toBeLessThan(log.indexOf("start C"));
    // B and C ran at the same time.
    expect(overlaps.find(([name]) => name === "B")?.[1]).toContain("C");
    // D started after both had ended.
    expect(log.indexOf("start D")).toBeGreaterThan(log.indexOf("end B"));
    expect(log.indexOf("start D")).toBeGreaterThan(log.indexOf("end C"));
    expect(result.final_state).toBe("D");
    expect(
      eventsOf("WorkflowStateEntered")
        .map((e) => e.state_name)
        .sort(),
    ).toEqual(["A", "B", "C", "D"]);
    expect(eventsOf("WorkflowExecutionCompleted")).toHaveLength(1);
  });

  it("never starts D when C fails, and fails the run naming C and D", async () => {
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(
      baseDefinition(DIAMOND, "A"),
    );
    const { log } = recordSteps({ C: 1 });

    const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

    expect(result.status).toBe("failed");
    expect(log).toContain("end B");
    expect(log).not.toContain("start D");
    expect(result.error).toContain("C");
    expect(result.error).toContain("held back: D");
    const failed = eventsOf("WorkflowExecutionFailed");
    expect(failed).toHaveLength(1);
    expect(failed[0].error).toContain("held back: D");
    expect(eventsOf("WorkflowExecutionCompleted")).toHaveLength(0);
  });

  // The orchestrator applies a run's events in order and refuses one that is
  // ahead. Side by side, steps sent theirs at the same time; one that was
  // refused three times was given up, every later one was then ahead for good,
  // the end of the run among them, and the run stood as running for ever.
  describe("events of steps that run side by side", () => {
    const FAN = {
      START: step("START"),
      ...Object.fromEntries(
        ["A", "B", "C", "D"].map((name) => [name, step(name, ["START"])]),
      ),
    };

    /** The orchestrator's intake: it takes the next event only. */
    function orderedIntake() {
      const seen = { applied: 0, refused: [] as number[], most: 0, now: 0 };
      activityMocks.publishEventActivity.mockImplementation(
        async (event: { temporal_sequence_number: number }) => {
          seen.now++;
          seen.most = Math.max(seen.most, seen.now);
          const ahead = event.temporal_sequence_number !== seen.applied + 1;
          // Shorter than a step, as an answer is.
          for (let i = 0; i < 5; i++) await Promise.resolve();
          seen.now--;
          if (ahead) {
            seen.refused.push(event.temporal_sequence_number);
            throw new Error(
              `event ${event.temporal_sequence_number} is ahead of the sequence`,
            );
          }
          seen.applied = event.temporal_sequence_number;
        },
      );
      return seen;
    }

    afterEach(() => patchModel.passedBefore.clear());

    it("are sent one after the other, and the run ends", async () => {
      activityMocks.fetchWorkflowDefinition.mockResolvedValue(
        baseDefinition(FAN, "START"),
      );
      const { overlaps } = recordSteps();
      const seen = orderedIntake();

      const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

      expect(seen.refused).toEqual([]);
      expect(seen.most).toBe(1);
      expect(result.status).toBe("completed");
      expect(eventsOf("WorkflowStateExited")).toHaveLength(5);
      // The steps themselves still run side by side.
      expect(overlaps.some(([, others]) => others.length > 0)).toBe(true);
    });

    it("one that is lost does not keep the later ones from being sent", async () => {
      activityMocks.fetchWorkflowDefinition.mockResolvedValue(
        baseDefinition(FAN, "START"),
      );
      recordSteps();
      activityMocks.publishEventActivity.mockImplementation(
        async (event: { event_type: string; state_name?: string }) => {
          await yieldTurns();
          if (
            event.event_type === "WorkflowStateEntered" &&
            event.state_name === "B"
          ) {
            throw new Error("lost");
          }
        },
      );

      const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

      expect(result.status).toBe("failed");
      expect(eventsOf("WorkflowStateExited").map((e) => e.state_name)).toEqual(
        expect.arrayContaining(["A", "C", "D"]),
      );
      expect(eventsOf("WorkflowExecutionFailed")).toHaveLength(1);
    });

    it("are repeated as they were for a run that sent them side by side", async () => {
      activityMocks.fetchWorkflowDefinition.mockResolvedValue(
        baseDefinition(FAN, "START"),
      );
      recordSteps();
      for (let i = 1; i < 60; i++) {
        patchModel.passedBefore.add(`events-in-order:${i}`);
      }
      let now = 0;
      let most = 0;
      activityMocks.publishEventActivity.mockImplementation(async () => {
        most = Math.max(most, ++now);
        await yieldTurns();
        now--;
      });

      const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

      expect(result.status).toBe("completed");
      expect(most).toBeGreaterThan(1);
    });

    it("leave no mark in a run whose steps follow one another", async () => {
      const marks: string[] = [];
      patchModel.asked = (mark) => marks.push(mark);
      try {
        activityMocks.fetchWorkflowDefinition.mockResolvedValue(
          baseDefinition({ A: step("A"), B: step("B", ["A"]) }, "A"),
        );
        recordSteps();
        orderedIntake();

        const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

        expect(result.status).toBe("completed");
        expect(marks.filter((m) => m.startsWith("events-in-order"))).toEqual(
          [],
        );
      } finally {
        patchModel.asked = undefined;
      }
    });
  });

  // Temporal takes no message over 4 MiB, and what steps side by side are
  // asked for with goes out in one.
  describe("large requests of steps that run side by side", () => {
    const MIB = 1024 * 1024;
    const part = "x".repeat(1.4 * MIB);
    const NAMES = ["A", "B", "C", "D"];
    const large = (name: string, env: Record<string, string>) => ({
      ...step(name, ["START"]),
      container_run_env: env,
    });

    /** Runs the steps, and answers what each workflow task asked for. */
    async function run(env: Record<string, string>) {
      const start = {
        ...step("START"),
        container_run_env: { INTENT_INPUTS: "{}" },
      };
      activityMocks.fetchWorkflowDefinition.mockResolvedValue(
        baseDefinition(
          {
            START: start,
            ...Object.fromEntries(
              NAMES.map((name) => [name, large(name, env)]),
            ),
          },
          "START",
        ),
      );
      const asked = new Map<number, number>();
      const names: string[] = [];
      activityMocks.executeContainerRunActivity.mockImplementation(
        async (params: { name: string }) => {
          const task = historyModel.historyLength;
          const weighs = Buffer.byteLength(JSON.stringify(params));
          asked.set(task, (asked.get(task) ?? 0) + weighs);
          names.push(params.name);
          await yieldTurns();
          return {
            exit_code: 0,
            stdout: "",
            stderr: "",
            duration_ms: 1,
            attempts: 1,
          };
        },
      );
      const marks: string[] = [];
      patchModel.asked = (mark) => marks.push(mark);
      try {
        const result = await aegis_workflow({
          workflow_id: "wf-1",
          input: { part },
        });
        return {
          result,
          names,
          most: Math.max(...asked.values()),
          waits: marks.filter((mark) => mark.startsWith("request-waits:")),
        };
      } finally {
        patchModel.asked = undefined;
      }
    }

    afterEach(() => patchModel.passedBefore.clear());

    it("go out in several messages, and the run ends completed", async () => {
      sleepMock.mockClear();
      const { result, names, most, waits } = await run({
        PART: "{{input.part}}",
        INTENT_INPUTS: "{}",
      });

      expect(result.status).toBe("completed");
      expect(names.sort()).toEqual([...NAMES, "START"]);
      expect(most).toBeLessThanOrEqual(3 * MIB);
      // The third of the large ones waits. Its timer begins the next task,
      // where the fourth finds room beside it and asks for no mark.
      expect(waits).toEqual(["request-waits:4"]);
      expect(sleepMock).toHaveBeenCalledTimes(1);
    });

    it("count the run's input that a step gets by itself", async () => {
      const { result, most } = await run({});

      expect(result.status).toBe("completed");
      expect(most).toBeLessThanOrEqual(3 * MIB);
    });

    it("are repeated for a run that sent them at once", async () => {
      for (let i = 1; i < 20; i++) {
        patchModel.passedBefore.add(`request-waits:${i}`);
      }
      const { result, most } = await run({
        PART: "{{input.part}}",
        INTENT_INPUTS: "{}",
      });

      expect(result.status).toBe("completed");
      expect(most).toBeGreaterThan(5 * MIB);
    });

    it("wait in a run whose first requests an older worker sent", async () => {
      patchModel.passedBefore.add("request-waits:4");
      sleepMock.mockClear();
      const { result, names, most, waits } = await run({
        PART: "{{input.part}}",
        INTENT_INPUTS: "{}",
      });

      expect(result.status).toBe("completed");
      expect(names).toHaveLength(NAMES.length + 1);
      expect(waits).toEqual(["request-waits:4", "request-waits:5"]);
      expect(sleepMock).toHaveBeenCalledTimes(1);
      // The third went out beside the first two, as it had; the last did not.
      expect(most).toBeGreaterThan(4 * MIB);
      expect(most).toBeLessThan(5 * MIB);
    });

    it("are not sent when their wait ends with an error", async () => {
      sleepMock.mockRejectedValueOnce(new Error("the wait ended"));
      const { result, names, most } = await run({
        PART: "{{input.part}}",
        INTENT_INPUTS: "{}",
      });

      expect(result.status).toBe("failed");
      expect(result.error).toContain("the wait ended");
      expect(names).toHaveLength(NAMES.length);
      expect(most).toBeLessThanOrEqual(3 * MIB);
    });

    it("count the name whose run limit is read", async () => {
      const agent = (needs?: string[]) => ({
        kind: "Agent" as const,
        agent: needs ? "{{input.part}}" : "writer",
        input: "go",
        ...(needs ? { needs } : {}),
        transitions: [],
      });
      activityMocks.fetchWorkflowDefinition.mockResolvedValue(
        baseDefinition(
          {
            START: agent(),
            ...Object.fromEntries(
              NAMES.map((name) => [name, agent(["START"])]),
            ),
          },
          "START",
        ),
      );
      const ran = { status: "completed", output: "done", iterations: 1 };
      activityMocks.executeAgentActivity.mockResolvedValue(ran);
      const asked = new Map<number, number>();
      agentRunLimitSecondsMock.mockImplementation(async () => {
        const task = historyModel.historyLength;
        asked.set(task, (asked.get(task) ?? 0) + 1);
        return 1800;
      });

      const result = await aegis_workflow({
        workflow_id: "wf-1",
        input: { part },
      });
      agentRunLimitSecondsMock.mockImplementation(async () => 1800);

      expect(result.status).toBe("completed");
      const times = [...asked.values()];
      expect(times.reduce((sum, n) => sum + n, 0)).toBe(NAMES.length + 1);
      // START's and two of the large ones at most.
      expect(Math.max(...times)).toBeLessThanOrEqual(3);
    });

    it("keep an agent's judged iterations in one payload", async () => {
      activityMocks.fetchWorkflowDefinition.mockResolvedValue(
        baseDefinition(
          {
            WRITE: {
              kind: "Agent",
              agent: "writer",
              input: "go",
              judges: [{ agent_id: "judge", weight: 1 }],
              transitions: [],
            },
          },
          "WRITE",
        ),
      );
      activityMocks.executeAgentActivity.mockResolvedValue({
        status: "completed",
        output: "x".repeat(1.2 * MIB),
        iterations: 1,
      });
      const verdict = { confidence: 1, reasoning: "" };
      activityMocks.validateOutputActivity
        .mockResolvedValueOnce({ ...verdict, score: 0.2, binary_valid: false })
        .mockResolvedValueOnce({ ...verdict, score: 0.9, binary_valid: true });

      const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

      expect(result.status).toBe("completed");
      const stored = activityMocks.storeTrajectoryPatternActivity.mock.calls;
      expect(stored).toHaveLength(1);
      expect(Buffer.byteLength(JSON.stringify(stored[0][0]))).toBeLessThan(
        2 * MIB,
      );
      const steps = stored[0][0].steps as Array<{ arguments_json: string }>;
      const told = steps.map((s) => JSON.parse(s.arguments_json));
      expect(told.map((s) => s.score)).toEqual([0.2, 0.9]);
      expect(told[0].output).toContain("bytes left out here");
    });

    it("leave no mark where they fit in one message", async () => {
      const { result, waits } = await run({ INTENT_INPUTS: "{}" });

      expect(result.status).toBe("completed");
      expect(waits).toEqual([]);
    });

    it("end the run failed when one is too large for any message", async () => {
      const { result, names } = await run({ PART: "{{input.part}}" });

      expect(result.status).toBe("failed");
      expect(result.error).toContain(`larger than ${2 * MIB} bytes`);
      expect(names).toEqual(["START"]);
    });
  });

  it("reports a needs state the run never reached as skipped", async () => {
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(
      baseDefinition(
        {
          A: {
            ...step("A"),
            transitions: [{ condition: "on_failure", target: "REPAIR" }],
          },
          REPAIR: step("REPAIR"),
          AFTER_REPAIR: step("AFTER_REPAIR", ["REPAIR"]),
        },
        "A",
      ),
    );
    const { log } = recordSteps();

    const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

    expect(result.status).toBe("completed");
    expect(log).not.toContain("start AFTER_REPAIR");
    const completed = eventsOf("WorkflowExecutionCompleted");
    expect(completed).toHaveLength(1);
    expect(completed[0].skipped_states).toEqual(["AFTER_REPAIR"]);
  });

  it("does not hold back a state that does not depend on the failure", async () => {
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(
      baseDefinition(
        {
          A: step("A"),
          LINT: step("LINT", ["A"]),
          TEST: step("TEST", ["A"]),
          AFTER_TEST: step("AFTER_TEST", ["TEST"]),
        },
        "A",
      ),
    );
    const { log } = recordSteps({ LINT: 1 });

    const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

    expect(result.status).toBe("failed");
    expect(log).toContain("end AFTER_TEST");
    expect(result.error).toContain("LINT");
    expect(result.error).not.toContain("held back");
  });

  it("sends a definition without needs through one branch, as before", async () => {
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(
      baseDefinition(
        {
          A: {
            ...step("A"),
            transitions: [{ condition: "always", target: "B" }],
          },
          B: step("B"),
        },
        "A",
      ),
    );
    recordSteps();

    const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

    expect(result.status).toBe("completed");
    expect(result.final_state).toBe("B");
    expect(eventsOf("WorkflowExecutionCompleted")[0].skipped_states).toBe(
      undefined,
    );
  });
});

// Zaru ITEM-1733: Temporal replays a run on the worker that takes it over, and
// leaves it standing still when the replay asks for an activity its history
// does not hold. A visit made on an older worker is repeated as it was.
describe("a run that an older worker began", () => {
  const passedBefore = (...marks: string[]) =>
    marks.forEach((mark) => patchModel.passedBefore.add(mark));
  const optionsOf = (activity: string) =>
    activityProxyReads
      .filter((read) => read.activity === activity)
      .map((read) => read.options as { taskQueue?: string });
  const image = (target?: string) => ({
    kind: "ImageBuild" as const,
    image_build: {
      name: "app",
      source: { tree: "repos/app", revision: "r1" },
      context: ".",
      file: "Dockerfile",
      destination: "app",
    },
    transitions: target ? [{ condition: "always" as const, target }] : [],
  });

  beforeEach(() => {
    for (const fn of Object.values(activityMocks)) {
      fn.mockReset();
    }
    activityProxyReads.length = 0;
    activityMocks.publishEventActivity.mockResolvedValue(undefined);
    activityMocks.executeContainerRunActivity.mockResolvedValue({
      exit_code: 0,
      stdout: "",
      stderr: "",
      duration_ms: 1,
      attempts: 1,
    });
    activityMocks.chooseBuildHostActivity.mockResolvedValue({
      task_queue: "aegis-agents@node-3",
    });
    activityMocks.runImageBuildActivity.mockResolvedValue({
      outcome: "built",
      image: `ghcr.io/x/app@sha256:${"a".repeat(64)}`,
      node_id: "node-3",
      duration_ms: 1,
    });
  });

  afterEach(() => patchModel.passedBefore.clear());

  it("asks no build host for a build it already sent, and asks one for its next", async () => {
    passedBefore("build-host:FIRST:1");
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(
      baseDefinition({ FIRST: image("SECOND"), SECOND: image() }, "FIRST"),
    );

    const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

    expect(result.status).toBe("completed");
    expect(activityMocks.chooseBuildHostActivity).toHaveBeenCalledTimes(1);
    expect(
      optionsOf("runImageBuildActivity").map((options) => options.taskQueue),
    ).toEqual([undefined, "aegis-agents@node-3"]);
  });

  it("enters no environment for a state it already passed", async () => {
    passedBefore("environment:DEPLOY:1");
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(
      baseDefinition(
        {
          DEPLOY: {
            kind: "ContainerRun",
            container_run_name: "deploy",
            container_run_image: "alpine:3.20",
            container_run_command: ["true"],
            environment: "production",
            transitions: [],
          },
        },
        "DEPLOY",
      ),
    );

    const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

    expect(result.status).toBe("completed");
    expect(activityMocks.runHostActionActivity).not.toHaveBeenCalled();
    expect(activityMocks.executeContainerRunActivity).toHaveBeenCalledTimes(1);
  });

  it("asks no node for the services of a state it already passed", async () => {
    passedBefore("service-node:TEST:1");
    activityMocks.startStateServicesActivity.mockResolvedValue({
      services: [],
    });
    activityMocks.stopStateServicesActivity.mockResolvedValue({ removed: 1 });
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(
      baseDefinition(
        {
          TEST: {
            kind: "ContainerRun",
            container_run_name: "test",
            container_run_image: "alpine:3.20",
            container_run_command: ["true"],
            services: [{ name: "db", image: "ghcr.io/x/db:1" }],
            transitions: [],
          },
        },
        "TEST",
      ),
    );

    await aegis_workflow({ workflow_id: "wf-1", input: {} });

    expect(activityMocks.startStateServicesActivity).toHaveBeenCalledTimes(1);
    expect(activityMocks.chooseStateNodeActivity).not.toHaveBeenCalled();
  });
});

// AEGIS ADR-152, Update `steps-by-size-2026-12-23` (zaru ITEM-1939): a
// container state runs, with its services, on the server the orchestrator found
// room on, and gives the room back when it has ended.
describe("a container state takes room on a server before it starts", () => {
  const ran = {
    exit_code: 0,
    stdout: "",
    stderr: "",
    duration_ms: 1,
    attempts: 1,
  };
  const check = {
    kind: "ContainerRun" as const,
    container_run_name: "check",
    container_run_image: "rust:1",
    container_run_command: ["cargo", "test"],
    transitions: [],
  };
  const queuesOf = (activity: string) =>
    activityProxyReads
      .filter((read) => read.activity === activity)
      .map((read) => (read.options as { taskQueue?: string }).taskQueue);
  const define = (state: Record<string, unknown>) =>
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(
      baseDefinition({ CHECK: { ...check, ...state } } as never, "CHECK"),
    );
  const run = () =>
    aegis_workflow({ workflow_id: "wf-1", input: {}, tenant_id: "t-1" });
  const asked = {
    workflow_execution_id: "exec-123",
    state_name: "CHECK",
    tenant_id: "t-1",
  };

  beforeEach(() => {
    for (const fn of Object.values(activityMocks)) {
      fn.mockReset();
    }
    activityProxyReads.length = 0;
    sleepMock.mockClear();
    activityMocks.publishEventActivity.mockResolvedValue(undefined);
    activityMocks.executeContainerRunActivity.mockResolvedValue(ran);
    activityMocks.startStateServicesActivity.mockResolvedValue({
      services: [],
    });
    activityMocks.stopStateServicesActivity.mockResolvedValue({ removed: 1 });
  });

  afterEach(() => patchModel.passedBefore.clear());

  it("runs its step and its services on the server it was given", async () => {
    activityMocks.takeStepRoomActivity.mockResolvedValue({ node_id: "node-2" });
    define({ services: [{ name: "db", image: "postgres:17", ports: [5432] }] });

    const result = await run();

    expect(result.status).toBe("completed");
    expect(activityMocks.takeStepRoomActivity).toHaveBeenCalledWith(asked);
    for (const activity of [
      "startStateServicesActivity",
      "executeContainerRunActivity",
      "stopStateServicesActivity",
    ]) {
      expect(queuesOf(activity)).toEqual(["aegis-agents@node-2"]);
    }
    expect(activityMocks.giveBackStepRoomActivity.mock.calls).toEqual([
      [asked],
    ]);
    expect(
      activityMocks.giveBackStepRoomActivity.mock.invocationCallOrder[0],
    ).toBeGreaterThan(
      activityMocks.stopStateServicesActivity.mock.invocationCallOrder[0],
    );
  });

  it("waits while the servers are full, and asks again", async () => {
    activityMocks.takeStepRoomActivity
      .mockResolvedValueOnce({ wait_seconds: 5 })
      .mockResolvedValueOnce({ wait_seconds: 15 })
      .mockResolvedValueOnce({ node_id: "node-1" });
    define({});

    const result = await run();

    expect(result.status).toBe("completed");
    expect(sleepMock.mock.calls).toEqual([[5_000], [15_000]]);
    expect(activityMocks.executeContainerRunActivity).toHaveBeenCalledTimes(1);
    expect(activityMocks.giveBackStepRoomActivity).toHaveBeenCalledTimes(1);
  });

  it("fails at once, with the numbers, when no server could hold it", async () => {
    const sentence =
      "Step CHECK asks for 16 GiB and 8 CPUs. The most a server here lends to one step is 12 GiB and 6 CPUs. Ask for less, or ask an operator for a larger server.";
    activityMocks.takeStepRoomActivity.mockResolvedValue({ refused: sentence });
    define({});

    const result = await run();

    expect(result.status).toBe("failed");
    expect(result.error).toContain(sentence);
    expect(sleepMock).not.toHaveBeenCalled();
    expect(activityMocks.executeContainerRunActivity).not.toHaveBeenCalled();
  });

  it("gives its room back when its step fails", async () => {
    activityMocks.takeStepRoomActivity.mockResolvedValue({ node_id: "node-1" });
    activityMocks.executeContainerRunActivity.mockRejectedValue(
      new Error("the engine went away"),
    );
    define({});

    expect((await run()).status).toBe("failed");
    expect(activityMocks.giveBackStepRoomActivity).toHaveBeenCalledTimes(1);
  });

  // The call to the orchestrator stands for all that a step does there: the
  // pull of its image, its mounts, its command, and the reading of what it
  // keeps. Whichever of them hangs, the call is what is never answered.
  it("gives its room back at its bound when its step is never answered", async () => {
    let now = 1_000_000;
    const clock = vi.spyOn(Date, "now").mockImplementation(() => now);
    vi.mocked(condition).mockImplementation(async (predicate, timeout) => {
      for (let i = 0; i < 50; i++) {
        if (predicate()) return true;
        await Promise.resolve();
      }
      if (typeof timeout === "number") now += timeout;
      return false;
    });
    activityMocks.takeStepRoomActivity.mockResolvedValue({ node_id: "node-1" });
    activityMocks.executeContainerRunActivity.mockReturnValue(
      new Promise(() => {}),
    );
    define({ container_run_resources: { timeout: "60m" } });

    try {
      const result = await run();

      expect(result.status).toBe("failed");
      expect(result.error).toBe("State CHECK timed out after 3660 s");
      expect(activityMocks.giveBackStepRoomActivity.mock.calls).toEqual([
        [asked],
      ]);
    } finally {
      clock.mockRestore();
      vi.mocked(condition).mockImplementation(async (predicate) => predicate());
    }
  });

  it("asks for the one server that holds its unpushed image", async () => {
    const image = `sha256:${"e".repeat(64)}`;
    activityMocks.takeStepRoomActivity.mockResolvedValue({ node_id: "node-3" });
    activityMocks.chooseBuildHostActivity.mockResolvedValue({
      task_queue: "aegis-agents@node-3",
    });
    activityMocks.runImageBuildActivity.mockResolvedValue({
      outcome: "built",
      image,
      image_id: image,
      node_id: "node-3",
      task_queue: "aegis-agents@node-3",
      duration_ms: 1,
      log: "",
    });
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(
      baseDefinition(
        {
          IMAGE: {
            kind: "ImageBuild",
            image_build: {
              name: "app",
              source: { tree: "repos/app", revision: "r1" },
              context: ".",
              file: "Dockerfile",
              destination: "app",
            },
            transitions: [{ condition: "always", target: "CHECK" }],
          },
          CHECK: {
            ...check,
            container_run_image: "{{{IMAGE.output.image}}}",
          },
        } as never,
        "IMAGE",
      ),
    );

    expect((await run()).status).toBe("completed");
    expect(activityMocks.takeStepRoomActivity.mock.calls).toEqual([
      [{ ...asked, only_node: "node-3" }],
    ]);
  });

  it("stays on the run's queue where the orchestrator places nothing", async () => {
    activityMocks.takeStepRoomActivity.mockResolvedValue({});
    define({});

    expect((await run()).status).toBe("completed");
    expect(queuesOf("executeContainerRunActivity")).toEqual([undefined]);
  });

  it("asks for no room for a visit an older worker made", async () => {
    patchModel.passedBefore.add("step-room:CHECK:1");
    define({});

    expect((await run()).status).toBe("completed");
    expect(activityMocks.takeStepRoomActivity).not.toHaveBeenCalled();
    expect(activityMocks.giveBackStepRoomActivity).not.toHaveBeenCalled();
  });

  it("says so when the server it was given takes none of its steps", async () => {
    activityMocks.takeStepRoomActivity.mockResolvedValue({ node_id: "node-1" });
    activityMocks.executeContainerRunActivity.mockRejectedValue(
      Object.assign(new Error("activity timed out"), {
        timeoutType: "SCHEDULE_TO_START",
      }),
    );
    define({});

    const result = await run();

    expect(result.status).toBe("failed");
    expect(result.error).toContain(
      "state CHECK was given room on server node-1, whose worker took none of its steps for 10 minutes",
    );
  });
});

// AEGIS ADR-174: an ImageBuild state runs through the orchestrator's
// RunImageBuild, never a ContainerRun. The worker renders the build, sends it
// with the state's bound, and records the image or fails the state.
describe("an ImageBuild state builds its image through RunImageBuild", () => {
  beforeEach(() => {
    for (const fn of Object.values(activityMocks)) {
      fn.mockReset();
    }
    vi.mocked(proxyActivities).mockClear();
    activityMocks.publishEventActivity.mockResolvedValue(undefined);
    activityMocks.chooseBuildHostActivity.mockResolvedValue({
      task_queue: "aegis-agents@node-1",
    });
  });

  const digest = `sha256:${"a".repeat(64)}`;

  function imageState(extra: Record<string, unknown> = {}) {
    return {
      kind: "ImageBuild" as const,
      image_build: {
        name: "Image — {{input.app}}",
        source: { tree: "repos/nuclear-notes", revision: "{{input.rev}}" },
        context: ".",
        file: "apps/{{input.app}}/Dockerfile",
        target: "{{input.app}}",
        platforms: ["linux/amd64"],
        build_args: { IMAGE_SHA: "{{input.rev}}" },
        destination: "nuclear-notes/{{input.app}}",
      },
      transitions: [
        { condition: "on_success" as const, target: "USE" },
        { condition: "on_failure" as const, target: "BROKEN" },
      ],
      ...extra,
    };
  }

  const followers = {
    USE: {
      kind: "Action" as const,
      action: "update_blackboard",
      args: { image: "{{{APP_IMAGE.output.image}}}" },
      transitions: [],
    },
    BROKEN: {
      kind: "Action" as const,
      action: "update_blackboard",
      args: { why: "{{{APP_IMAGE.output.sentence}}}" },
      transitions: [],
    },
  };

  it("sends the rendered build with its state and bound, and records the image for later states", async () => {
    activityMocks.runImageBuildActivity.mockResolvedValue({
      outcome: "built",
      image: `registry.example/nuclear-notes/web@${digest}`,
      image_id: `sha256:${"b".repeat(64)}`,
      registry: "registry.example",
      digest,
      node_id: "node-1",
      duration_ms: 61000,
      log: "STEP 1/9",
    });
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(
      baseDefinition(
        {
          APP_IMAGE: imageState({
            timeout: "900s",
          }),
          ...followers,
        },
        "APP_IMAGE",
      ),
    );

    const result = await aegis_workflow({
      workflow_id: "wf-1",
      input: { app: "web", rev: "8139" },
      tenant_id: "tenant-a",
    });

    expect(activityMocks.executeContainerRunActivity).not.toHaveBeenCalled();
    expect(activityMocks.runImageBuildActivity).toHaveBeenCalledTimes(1);
    expect(activityMocks.runImageBuildActivity.mock.calls[0][0]).toEqual({
      workflow_execution_id: "exec-123",
      state_name: "APP_IMAGE",
      name: "Image — web",
      source: { tree: "repos/nuclear-notes", revision: "8139" },
      context: ".",
      file: "apps/web/Dockerfile",
      target: "web",
      platforms: ["linux/amd64"],
      build_args: { IMAGE_SHA: "8139" },
      destination: "nuclear-notes/web",
      timeout: "900s",
      tenant_id: "tenant-a",
      most_answered: expect.any(Number),
    });
    expect(proxyActivities).toHaveBeenCalledWith({
      // The state's 900 s, the six hours it may wait for another build, 60 s.
      startToCloseTimeout: "22560 seconds",
      heartbeatTimeout: "2 minutes",
      retry: { maximumAttempts: 3 },
      taskQueue: "aegis-agents@node-1",
    });
    expect(result.status).toBe("completed");
    expect(result.final_state).toBe("USE");
    expect(result.blackboard?.APP_IMAGE).toEqual({
      status: "success",
      exit_code: 0,
      output: {
        image: `registry.example/nuclear-notes/web@${digest}`,
        image_id: `sha256:${"b".repeat(64)}`,
        registry: "registry.example",
        digest,
        node_id: "node-1",
        duration_ms: 61000,
      },
    });
    expect(result.blackboard?.image).toBe(
      `registry.example/nuclear-notes/web@${digest}`,
    );
  });

  it("sends the default bound when the state declares no timeout, and its network as the mapper gave it", async () => {
    const network = { egress: [{ preset: "npm", ports: [] }], peers: [] };
    activityMocks.runImageBuildActivity.mockResolvedValue({
      outcome: "built",
      image: `sha256:${"c".repeat(64)}`,
      image_id: `sha256:${"c".repeat(64)}`,
      node_id: "node-2",
      duration_ms: 5,
      log: "",
    });
    const state = imageState();
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(
      baseDefinition(
        {
          APP_IMAGE: {
            ...state,
            image_build: {
              ...state.image_build,
              target: undefined,
              network,
            },
          },
          ...followers,
        },
        "APP_IMAGE",
      ),
    );

    await aegis_workflow({
      workflow_id: "wf-1",
      input: { app: "web", rev: "8139" },
    });

    const sent = activityMocks.runImageBuildActivity.mock.calls[0][0];
    expect(sent.timeout).toBe("3600s");
    expect(sent.network).toEqual(network);
    expect(sent).not.toHaveProperty("target");
    expect(proxyActivities).toHaveBeenCalledWith({
      startToCloseTimeout: "25260 seconds",
      heartbeatTimeout: "2 minutes",
      retry: { maximumAttempts: 3 },
      taskQueue: "aegis-agents@node-1",
    });
  });

  it.each([
    ["refused", "node node-1 is not a build host"],
    [
      "failed",
      "the build failed: a fetch of registry.npmjs.org was not declared",
    ],
    ["timed_out", "stopped at 900s; its partial image was removed"],
  ])(
    "fails the state when the build is %s, with the sentence and log, and on_failure takes it",
    async (outcome, sentence) => {
      activityMocks.runImageBuildActivity.mockResolvedValue({
        outcome,
        node_id: "node-1",
        duration_ms: 12,
        log: "STEP 3/9: RUN npm ci",
        sentence,
      });
      activityMocks.fetchWorkflowDefinition.mockResolvedValue(
        baseDefinition({ APP_IMAGE: imageState(), ...followers }, "APP_IMAGE"),
      );

      const result = await aegis_workflow({
        workflow_id: "wf-1",
        input: { app: "web", rev: "8139" },
      });

      expect(activityMocks.runImageBuildActivity).toHaveBeenCalledTimes(1);
      expect(result.final_state).toBe("BROKEN");
      expect(result.blackboard?.APP_IMAGE).toEqual({
        status: "failed",
        exit_code: 1,
        error: sentence,
        output: {
          outcome,
          sentence,
          log: "STEP 3/9: RUN npm ci",
          node_id: "node-1",
          duration_ms: 12,
        },
      });
      expect(result.blackboard?.why).toBe(sentence);
    },
  );

  it("fails the state with the transport's error once the activity's attempts are spent", async () => {
    activityMocks.runImageBuildActivity.mockRejectedValue(
      new Error("UNAVAILABLE: orchestrator"),
    );
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(
      baseDefinition({ APP_IMAGE: imageState(), ...followers }, "APP_IMAGE"),
    );

    const result = await aegis_workflow({
      workflow_id: "wf-1",
      input: { app: "web", rev: "8139" },
    });

    expect(result.final_state).toBe("BROKEN");
    expect(result.blackboard?.APP_IMAGE.status).toBe("failed");
    expect(String(result.blackboard?.why)).toContain(
      "UNAVAILABLE: orchestrator",
    );
  });

  it("fails a state with no build before any call", async () => {
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(
      baseDefinition(
        {
          APP_IMAGE: { ...imageState(), image_build: undefined },
          ...followers,
        },
        "APP_IMAGE",
      ),
    );

    const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

    expect(activityMocks.runImageBuildActivity).not.toHaveBeenCalled();
    expect(result.status).toBe("failed");
  });
});

// AEGIS ADR-174 D6: an image built with no publish binding stays in its build
// host's store as `sha256:<id>`, so the run's later states that name it run on
// that host. Every member's worker polls the run's queue, so the state that
// uses the image is sent to the build host's own queue, which the build's
// worker answered.
describe("an unpushed image's later states run on its build host", () => {
  beforeEach(() => {
    for (const fn of Object.values(activityMocks)) {
      fn.mockReset();
    }
    vi.mocked(proxyActivities).mockClear();
    activityProxyReads.length = 0;
    activityMocks.publishEventActivity.mockResolvedValue(undefined);
    activityMocks.startStateServicesActivity.mockResolvedValue({
      services: [],
    });
    activityMocks.stopStateServicesActivity.mockResolvedValue({ removed: 1 });
    activityMocks.chooseBuildHostActivity.mockResolvedValue({
      task_queue: queueOf("node-1"),
    });
    activityMocks.executeContainerRunActivity.mockResolvedValue({
      exit_code: 0,
      stdout: "",
      stderr: "",
      duration_ms: 1,
      attempts: 1,
    });
  });

  const local = (c: string) => `sha256:${c.repeat(64)}`;
  const queueOf = (node: string) => `aegis-agents@${node}`;

  function built(
    image: string,
    node: string,
    extra: Record<string, unknown> = {},
  ) {
    return {
      outcome: "built",
      image,
      image_id: image,
      node_id: node,
      duration_ms: 5,
      log: "",
      ...extra,
    };
  }

  function build(next: string, buildArgs: Record<string, string> = {}) {
    return {
      kind: "ImageBuild" as const,
      image_build: {
        name: "pgbouncer",
        source: { tree: "repos/aegis-orchestrator", revision: "8401" },
        context: ".",
        file: "docker/pgbouncer/Dockerfile",
        build_args: buildArgs,
        destination: "aegis/pgbouncer",
      },
      transitions: [{ condition: "on_success" as const, target: next }],
    };
  }

  function test(image: string, serviceImage: string) {
    return {
      kind: "ContainerRun" as const,
      container_run_name: "test",
      container_run_image: image,
      container_run_command: ["cargo", "test"],
      services: [{ name: "pgbouncer", image: serviceImage, ports: [6432] }],
      transitions: [],
    };
  }

  /** The task queue of each proxy the run took `activity` from. */
  const queuesOf = (activity: string) =>
    activityProxyReads
      .filter((read) => read.activity === activity)
      .map((read) => (read.options as { taskQueue?: string }).taskQueue);

  it("runs the state that uses the image, and its services, on the build host's queue", async () => {
    activityMocks.runImageBuildActivity.mockResolvedValue(
      built(local("c"), "node-2", { task_queue: queueOf("node-2") }),
    );
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(
      baseDefinition(
        {
          PGBOUNCER_IMAGE: build("TEST"),
          TEST: test("rust:1", "{{{PGBOUNCER_IMAGE.output.image}}}"),
        },
        "PGBOUNCER_IMAGE",
      ),
    );

    const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

    expect(result.status).toBe("completed");
    expect(result.blackboard?.PGBOUNCER_IMAGE.output.task_queue).toBe(
      queueOf("node-2"),
    );
    expect(
      activityMocks.startStateServicesActivity.mock.calls[0][0].services[0]
        .image,
    ).toBe(local("c"));
    expect(queuesOf("startStateServicesActivity")).toEqual([queueOf("node-2")]);
    expect(queuesOf("executeContainerRunActivity")).toEqual([
      queueOf("node-2"),
    ]);
    expect(queuesOf("stopStateServicesActivity")).toEqual([queueOf("node-2")]);
  });

  it("runs a later build whose build argument names the image on the same host", async () => {
    activityMocks.runImageBuildActivity
      .mockResolvedValueOnce(
        built(local("a"), "node-1", { task_queue: queueOf("node-1") }),
      )
      .mockResolvedValueOnce(
        built(local("b"), "node-1", { task_queue: queueOf("node-1") }),
      );
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(
      baseDefinition(
        {
          BASE_IMAGE: build("APP_IMAGE"),
          APP_IMAGE: {
            ...build("TEST", { BASE: "{{{BASE_IMAGE.output.image}}}" }),
          },
          TEST: test("{{{APP_IMAGE.output.image}}}", "postgres:17"),
        },
        "BASE_IMAGE",
      ),
    );

    const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

    expect(result.status).toBe("completed");
    expect(queuesOf("runImageBuildActivity")).toEqual([
      queueOf("node-1"),
      queueOf("node-1"),
    ]);
    expect(queuesOf("executeContainerRunActivity")).toEqual([
      queueOf("node-1"),
    ]);
  });

  // A service runs in the engine of the node that started it and only that
  // node's steps reach it, so a state with services is kept on one node even
  // when its images are pushed, as they are once a tree publishes.
  describe("a state with services and no unpushed image", () => {
    const pushed = `ghcr.io/100monkeys-ai/aegis/pgbouncer@sha256:${"d".repeat(64)}`;
    const only = (state: ReturnType<typeof test>) =>
      activityMocks.fetchWorkflowDefinition.mockResolvedValue(
        baseDefinition({ TEST: state }, "TEST"),
      );

    it("starts its services, runs its step and stops them on the node that takes it", async () => {
      activityMocks.chooseStateNodeActivity.mockResolvedValue({
        task_queue: queueOf("node-3"),
      });
      only(test("rust:1", pushed));

      const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

      expect(result.status).toBe("completed");
      expect(activityMocks.chooseStateNodeActivity).toHaveBeenCalledTimes(1);
      expect(queuesOf("chooseStateNodeActivity")).toEqual([undefined]);
      for (const activity of [
        "startStateServicesActivity",
        "executeContainerRunActivity",
        "stopStateServicesActivity",
      ]) {
        expect(queuesOf(activity)).toEqual([queueOf("node-3")]);
      }
    });

    it("stops them on that node when they do not start", async () => {
      activityMocks.chooseStateNodeActivity.mockResolvedValue({
        task_queue: queueOf("node-3"),
      });
      activityMocks.startStateServicesActivity.mockRejectedValue(
        new Error("service pgbouncer of state TEST did not start: exited"),
      );
      only(test("rust:1", pushed));

      const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

      expect(result.status).toBe("failed");
      expect(activityMocks.executeContainerRunActivity).not.toHaveBeenCalled();
      expect(queuesOf("stopStateServicesActivity")).toEqual([
        queueOf("node-3"),
      ]);
    });

    it("stays on the run's queue when the worker names no node", async () => {
      activityMocks.chooseStateNodeActivity.mockResolvedValue({});
      only(test("rust:1", pushed));

      const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

      expect(result.status).toBe("completed");
      expect(queuesOf("startStateServicesActivity")).toEqual([undefined]);
      expect(queuesOf("executeContainerRunActivity")).toEqual([undefined]);
    });

    it("asks for no node for a state without services", async () => {
      only({ ...test("rust:1", pushed), services: [] });

      await aegis_workflow({ workflow_id: "wf-1", input: {} });

      expect(activityMocks.chooseStateNodeActivity).not.toHaveBeenCalled();
    });
  });

  it("asks for no node for a state its unpushed image already places", async () => {
    activityMocks.runImageBuildActivity.mockResolvedValue(
      built(local("c"), "node-2", { task_queue: queueOf("node-2") }),
    );
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(
      baseDefinition(
        {
          PGBOUNCER_IMAGE: build("TEST"),
          TEST: test("rust:1", "{{{PGBOUNCER_IMAGE.output.image}}}"),
        },
        "PGBOUNCER_IMAGE",
      ),
    );

    await aegis_workflow({ workflow_id: "wf-1", input: {} });

    expect(activityMocks.chooseStateNodeActivity).not.toHaveBeenCalled();
  });

  // Zaru ITEM-1681: every member's worker polls the run's queue, and one
  // that is no build host refuses the build, so a run's first build asks the
  // queue only the build hosts of its tenant poll.
  it("asks the build hosts of the run's tenant which takes its builds, once, and sends every build there", async () => {
    activityMocks.chooseBuildHostActivity.mockResolvedValue({
      task_queue: queueOf("node-3"),
    });
    activityMocks.runImageBuildActivity
      .mockResolvedValueOnce(
        built(local("a"), "node-3", { task_queue: queueOf("node-3") }),
      )
      .mockResolvedValueOnce(
        built(local("b"), "node-3", { task_queue: queueOf("node-3") }),
      );
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(
      baseDefinition(
        {
          APP_IMAGE: build("PGBOUNCER_IMAGE"),
          PGBOUNCER_IMAGE: build("TEST"),
          TEST: test(
            "{{{APP_IMAGE.output.image}}}",
            "{{{PGBOUNCER_IMAGE.output.image}}}",
          ),
        },
        "APP_IMAGE",
      ),
    );

    const result = await aegis_workflow({
      workflow_id: "wf-1",
      input: {},
      tenant_id: "t-1",
    });

    expect(result.status).toBe("completed");
    expect(activityMocks.chooseBuildHostActivity).toHaveBeenCalledTimes(1);
    expect(
      activityProxyReads.find(
        (read) => read.activity === "chooseBuildHostActivity",
      )?.options,
    ).toEqual({
      taskQueue: "aegis-agents@image-builds@t-1",
      scheduleToStartTimeout: "3540 seconds",
      startToCloseTimeout: "1 minute",
      retry: { maximumAttempts: 3 },
    });
    expect(queuesOf("runImageBuildActivity")).toEqual([
      queueOf("node-3"),
      queueOf("node-3"),
    ]);
    expect(queuesOf("executeContainerRunActivity")).toEqual([
      queueOf("node-3"),
    ]);
  });

  it("sends builds that start together to one host, though two answer", async () => {
    activityMocks.chooseBuildHostActivity
      .mockResolvedValueOnce({ task_queue: queueOf("node-1") })
      .mockResolvedValueOnce({ task_queue: queueOf("node-2") });
    activityMocks.runImageBuildActivity.mockImplementation(
      async ({ state_name }: { state_name: string }) =>
        built(local(state_name === "APP_IMAGE" ? "a" : "b"), "node-1", {
          task_queue: queueOf("node-1"),
        }),
    );
    const start = {
      kind: "ContainerRun" as const,
      container_run_name: "start",
      container_run_image: "alpine:3",
      container_run_command: ["true"],
      transitions: [],
    };
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(
      baseDefinition(
        {
          START: start,
          APP_IMAGE: {
            ...build("TEST"),
            needs: ["START"],
            transitions: [],
          },
          PGBOUNCER_IMAGE: {
            ...build("TEST"),
            needs: ["START"],
            transitions: [],
          },
          TEST: {
            ...test(
              "{{{APP_IMAGE.output.image}}}",
              "{{{PGBOUNCER_IMAGE.output.image}}}",
            ),
            needs: ["APP_IMAGE", "PGBOUNCER_IMAGE"],
          },
        },
        "START",
      ),
    );

    const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

    expect(result.status).toBe("completed");
    expect(queuesOf("runImageBuildActivity")).toEqual([
      queueOf("node-1"),
      queueOf("node-1"),
    ]);
  });

  it("fails a build no build host of its tenant takes in time, naming the tenant and the wait", async () => {
    activityMocks.chooseBuildHostActivity.mockRejectedValue(
      Object.assign(new Error("Activity task timed out"), {
        cause: Object.assign(new Error("activity ScheduleToStart timeout"), {
          timeoutType: "SCHEDULE_TO_START",
        }),
      }),
    );
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(
      baseDefinition(
        {
          APP_IMAGE: {
            ...build("TEST"),
            timeout: "300s",
            transitions: [
              { condition: "on_success" as const, target: "TEST" },
              { condition: "on_failure" as const, target: "BROKEN" },
            ],
          },
          TEST: test("{{{APP_IMAGE.output.image}}}", "postgres:17"),
          BROKEN: {
            kind: "Action" as const,
            action: "update_blackboard",
            args: { why: "{{{APP_IMAGE.output.sentence}}}" },
            transitions: [],
          },
        },
        "APP_IMAGE",
      ),
    );

    const result = await aegis_workflow({
      workflow_id: "wf-1",
      input: {},
      tenant_id: "t-1",
    });

    expect(activityMocks.runImageBuildActivity).not.toHaveBeenCalled();
    expect(result.final_state).toBe("BROKEN");
    expect(result.blackboard?.why).toBe(
      "image build: no build host of tenant t-1 took the build within 270 s",
    );
  });

  // aegis-architecture ITEM-285: an unpushed image routes a state only when
  // the run's own image.build built it, by the run's own record of its builds
  // (DEC-174 CLAUSE-1003).
  const unrecorded = {
    pin: { output: { image: local("f"), task_queue: queueOf("node-9") } },
  };

  it("routes a ContainerRun and its services by the run's record, not by the workflow's context", async () => {
    const definition = baseDefinition(
      {
        TEST: test(
          `docker.io/library/rust@${local("f")}`,
          `docker.io/library/postgres@${local("f")}`,
        ),
      },
      "TEST",
    );
    definition.context = unrecorded;
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(definition);

    const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

    expect(result.status).toBe("completed");
    expect(queuesOf("startStateServicesActivity")).toEqual([undefined]);
    expect(queuesOf("executeContainerRunActivity")).toEqual([undefined]);
  });

  it("routes a ContainerRun by the run's record, not by the blackboard overrides", async () => {
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(
      baseDefinition(
        { TEST: test(`docker.io/library/rust@${local("f")}`, "postgres:16") },
        "TEST",
      ),
    );

    const result = await aegis_workflow({
      workflow_id: "wf-1",
      input: {},
      blackboard: unrecorded,
    });

    expect(result.status).toBe("completed");
    expect(queuesOf("executeContainerRunActivity")).toEqual([undefined]);
  });

  it("sends an image.build that names an image of no record to the run's own build host", async () => {
    activityMocks.runImageBuildActivity.mockResolvedValue(
      built(local("c"), "node-1", { task_queue: queueOf("node-1") }),
    );
    const definition = baseDefinition(
      {
        PGBOUNCER_IMAGE: build("TEST", { BASE: `x@${local("f")}` }),
        TEST: test("rust:1", "postgres:16"),
      },
      "PGBOUNCER_IMAGE",
    );
    definition.context = unrecorded;
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(definition);

    const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

    expect(result.status).toBe("completed");
    expect(queuesOf("runImageBuildActivity")).toEqual([queueOf("node-1")]);
  });

  it("keeps the run's own queue for a state that uses a pushed image", async () => {
    const pushed = `registry.example/aegis/pgbouncer@${local("d")}`;
    activityMocks.runImageBuildActivity.mockResolvedValue(
      built(pushed, "node-1", {
        image_id: local("e"),
        registry: "registry.example",
        digest: local("d"),
        task_queue: queueOf("node-1"),
      }),
    );
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(
      baseDefinition(
        {
          PGBOUNCER_IMAGE: build("TEST"),
          TEST: test("rust:1", "{{{PGBOUNCER_IMAGE.output.image}}}"),
        },
        "PGBOUNCER_IMAGE",
      ),
    );

    const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

    expect(result.status).toBe("completed");
    expect(result.blackboard?.PGBOUNCER_IMAGE.output).not.toHaveProperty(
      "task_queue",
    );
    expect(queuesOf("startStateServicesActivity")).toEqual([undefined]);
    expect(queuesOf("executeContainerRunActivity")).toEqual([undefined]);
  });

  it("keeps the run's own queue when the build's worker polls no queue of its node's", async () => {
    activityMocks.runImageBuildActivity.mockResolvedValue(
      built(local("c"), "node-1"),
    );
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(
      baseDefinition(
        {
          PGBOUNCER_IMAGE: build("TEST"),
          TEST: test("rust:1", "{{{PGBOUNCER_IMAGE.output.image}}}"),
        },
        "PGBOUNCER_IMAGE",
      ),
    );

    const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

    expect(result.status).toBe("completed");
    expect(queuesOf("executeContainerRunActivity")).toEqual([undefined]);
  });

  it("fails a state that uses unpushed images built on two hosts, and starts none of it", async () => {
    activityMocks.runImageBuildActivity
      .mockResolvedValueOnce(
        built(local("a"), "node-1", { task_queue: queueOf("node-1") }),
      )
      .mockResolvedValueOnce(
        built(local("b"), "node-2", { task_queue: queueOf("node-2") }),
      );
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(
      baseDefinition(
        {
          APP_IMAGE: build("PGBOUNCER_IMAGE"),
          PGBOUNCER_IMAGE: build("TEST"),
          TEST: test(
            "{{{APP_IMAGE.output.image}}}",
            "{{{PGBOUNCER_IMAGE.output.image}}}",
          ),
        },
        "APP_IMAGE",
      ),
    );

    const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

    expect(result.status).toBe("failed");
    expect(result.error).toContain(
      "state TEST uses unpushed images built on different hosts",
    );
    expect(activityMocks.startStateServicesActivity).not.toHaveBeenCalled();
    expect(activityMocks.executeContainerRunActivity).not.toHaveBeenCalled();
  });
});

describe("aegis_workflow concurrency groups (AEGIS ADR-050, Update of 2026-12-19, E4)", () => {
  /** The run's handler for the mutex's notices, as the run registered it. */
  const noticeHandler = () =>
    vi
      .mocked(setHandler)
      .mock.calls.find(
        ([signal]) => (signal as { signal?: string })?.signal === "concurrency",
      )?.[1] as (notice: Record<string, unknown>) => void;

  const events = () =>
    activityMocks.publishEventActivity.mock.calls.map(
      ([e]) => e as Record<string, any>,
    );

  const step = (name: string) => ({
    kind: "ContainerRun" as const,
    container_run_name: name,
    container_run_image: "node:22",
    container_run_command: ["true"],
    transitions: [],
  });

  beforeEach(() => {
    for (const fn of Object.values(activityMocks)) fn.mockReset();
    groupMocks.startChild.mockReset();
    groupMocks.externalSignal.mockReset();
    vi.mocked(setHandler).mockClear();
    activityMocks.publishEventActivity.mockResolvedValue(undefined);
    activityMocks.executeContainerRunActivity.mockResolvedValue({
      exit_code: 0,
      stdout: "",
      stderr: "",
      duration_ms: 1,
      attempts: 1,
    });
  });

  it("asks the tenant's group mutex with its rendered group, runs once granted, and releases the group at its end", async () => {
    activityMocks.fetchWorkflowDefinition.mockResolvedValue({
      ...baseDefinition({ BUILD: step("build") }),
      concurrency: {
        group: "deploy-{{input.environment}}",
        cancel_in_progress: true,
      },
    });
    groupMocks.startChild.mockImplementation(async () => {
      noticeHandler()({ group: "deploy-production", kind: "granted" });
    });

    const result = await aegis_workflow({
      workflow_id: "wf-1",
      tenant_id: "tenant-a",
      input: { environment: "production" },
    });

    expect(result.status).toBe("completed");
    expect(groupMocks.startChild).toHaveBeenCalledWith(
      "aegis_concurrency_group",
      {
        workflowId: "aegis-concurrency:tenant-a:deploy-production",
        args: [
          {
            tenant_id: "tenant-a",
            group: "deploy-production",
            first: { execution_id: "exec-123", cancel_in_progress: true },
          },
        ],
        parentClosePolicy: "ABANDON",
      },
    );
    expect(groupMocks.externalSignal).toHaveBeenCalledWith(
      "aegis-concurrency:tenant-a:deploy-production",
      { signal: "releaseGroup" },
      "exec-123",
      undefined,
    );
    expect(events().map((e) => e.event_type)).not.toContain(
      "WorkflowConcurrencyWaiting",
    );
  });

  it("waits while another run holds the group, publishing the group and the holder, then starts", async () => {
    activityMocks.fetchWorkflowDefinition.mockResolvedValue({
      ...baseDefinition({ BUILD: step("build") }),
      concurrency: { group: "deploy-staging" },
    });
    groupMocks.startChild.mockImplementation(async () => {
      noticeHandler()({
        group: "deploy-staging",
        kind: "waiting",
        holder_execution_id: "exec-1",
      });
    });
    activityMocks.publishEventActivity.mockImplementation(async (e: any) => {
      if (e.event_type === "WorkflowConcurrencyWaiting") {
        noticeHandler()({ group: "deploy-staging", kind: "granted" });
      }
    });

    const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

    expect(result.status).toBe("completed");
    const waiting = events().find(
      (e) => e.event_type === "WorkflowConcurrencyWaiting",
    );
    expect(waiting).toMatchObject({
      group: "deploy-staging",
      holder_execution_id: "exec-1",
    });
    const types = events().map((e) => e.event_type);
    expect(types.indexOf("WorkflowConcurrencyWaiting")).toBeLessThan(
      types.indexOf("WorkflowStateEntered"),
    );
  });

  it("a waiter superseded by a newer run ends cancelled with the reason and starts nothing", async () => {
    activityMocks.fetchWorkflowDefinition.mockResolvedValue({
      ...baseDefinition({ BUILD: step("build") }),
      concurrency: { group: "deploy-staging" },
    });
    groupMocks.startChild.mockImplementation(async () => {
      noticeHandler()({
        group: "deploy-staging",
        kind: "superseded",
        by: "exec-3",
      });
    });

    const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

    expect(result).toMatchObject({
      status: "cancelled",
      error: "superseded by exec-3",
    });
    expect(
      events().find((e) => e.event_type === "WorkflowExecutionCancelled"),
    ).toMatchObject({
      reason: "superseded by exec-3",
    });
    expect(activityMocks.executeContainerRunActivity).not.toHaveBeenCalled();
    expect(events().map((e) => e.event_type)).not.toContain(
      "WorkflowStateEntered",
    );
  });

  it("a group whose name renders too long is refused, and nothing is asked", async () => {
    activityMocks.fetchWorkflowDefinition.mockResolvedValue({
      ...baseDefinition({ BUILD: step("build") }),
      concurrency: { group: "deploy-{{input.name}}" },
    });

    const result = await aegis_workflow({
      workflow_id: "wf-1",
      tenant_id: "tenant-a",
      input: { name: "x".repeat(300) },
    });

    expect(result.status).toBe("failed");
    // 255 bytes for the id, less `aegis-concurrency:tenant-a:`.
    expect(result.error).toContain("at most 228 bytes long; it has 307");
    expect(groupMocks.startChild).not.toHaveBeenCalled();
    expect(groupMocks.externalSignal).not.toHaveBeenCalled();
    expect(activityMocks.executeContainerRunActivity).not.toHaveBeenCalled();
  });

  it("a state's group is held only while that state runs", async () => {
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(
      baseDefinition(
        {
          MIGRATE: {
            ...step("migrate"),
            concurrency: { group: "deploy-production" },
            transitions: [{ condition: "on_success", target: "AFTER" }],
          },
          AFTER: step("after"),
        },
        "MIGRATE",
      ),
    );
    const order: string[] = [];
    groupMocks.startChild.mockImplementation(async (_t: string, opts: any) => {
      order.push(`ask ${opts.args[0].first.state_name}`);
      noticeHandler()({
        group: "deploy-production",
        kind: "granted",
        state_name: "MIGRATE",
      });
    });
    groupMocks.externalSignal.mockImplementation(
      async (_id: string, _s: unknown, _e: string, state?: string) => {
        order.push(`release ${state}`);
      },
    );
    activityMocks.executeContainerRunActivity.mockImplementation(
      async (req: any) => {
        order.push(`run ${req.name ?? req.container_run_name ?? "step"}`);
        return {
          exit_code: 0,
          stdout: "",
          stderr: "",
          duration_ms: 1,
          attempts: 1,
        };
      },
    );

    const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

    expect(result.status).toBe("completed");
    expect(order[0]).toBe("ask MIGRATE");
    expect(order[2]).toBe("release MIGRATE");
    expect(order).toHaveLength(4);
  });
});

// AEGIS ADR-087 D4 (aegis-architecture ITEM-104): a run's ephemeral
// workspace is destroyed on any terminal state and on cancellation. The
// destruction ran inside the run's own scope, so a cancelled run's request
// was refused and the volume waited out its one-hour TTL; a run that ended
// before its steps (superseded while waiting for its group) never asked.
// aegis-architecture ITEM-448: a run is its Temporal workflow id, so a child
// started under any other id tells its events for a run nobody recorded.
describe("a Subworkflow state's child run (ADR-065)", () => {
  /** The events told, with their place in the run's order. */
  let told: Array<{
    event_type: string;
    temporal_sequence_number: number;
    child_execution_id?: string;
  }> = [];

  const cancelled = () =>
    Object.assign(new Error("Workflow cancelled"), {
      name: "CancelledFailure",
    });

  const parentOf = (
    mode?: "blocking" | "fire_and_forget",
    transitions: unknown[] = [],
  ) =>
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(
      baseDefinition(
        {
          CHILD: {
            kind: "Subworkflow",
            subworkflow_id: "child-workflow",
            subworkflow_mode: mode,
            transitions,
          },
          NOTIFY: {
            kind: "Action",
            action: "update_blackboard",
            args: { note: "the child was not started" },
            transitions: [],
          },
        } as any,
        "CHILD",
      ),
    );

  const childTold = () =>
    told.find((event) => event.event_type === "SubworkflowTriggered")
      ?.child_execution_id;

  /** The orchestrator refuses the child when it is told of it. */
  const refusesTheChild = () =>
    activityMocks.publishEventActivity.mockImplementation(
      async (event: (typeof told)[number]) => {
        if (event.event_type === "SubworkflowTriggered") {
          throw new Error("Sub-workflows run at most 3 deep");
        }
        told.push(event);
      },
    );

  beforeEach(() => {
    for (const fn of Object.values(activityMocks)) fn.mockReset();
    groupMocks.startChild.mockReset();
    groupMocks.executeChild.mockReset();
    groupMocks.executeChild.mockResolvedValue({ status: "completed" });
    cancellationModel.rootCancelled = false;
    cancellationModel.nonCancellableDepth = 0;
    told = [];
    activityMocks.publishEventActivity.mockImplementation(
      async (event: (typeof told)[number]) => {
        if (
          cancellationModel.rootCancelled &&
          cancellationModel.nonCancellableDepth === 0
        ) {
          throw cancelled();
        }
        told.push(event);
      },
    );
  });

  afterEach(() => {
    cancellationModel.rootCancelled = false;
    patchModel.passedBefore.clear();
  });

  it("starts a child it waits for under the id it told, and passes its own end on", async () => {
    parentOf("blocking");

    const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

    expect(result.status).toBe("completed");
    expect(childTold()).toBeTruthy();
    expect(groupMocks.executeChild).toHaveBeenCalledWith(
      "aegis_workflow",
      expect.objectContaining({
        workflowId: childTold(),
        parentClosePolicy: "REQUEST_CANCEL",
        cancellationType: "WAIT_CANCELLATION_COMPLETED",
      }),
    );
  });

  it("starts a child it does not wait for under the id it told, and lets it outlive the run", async () => {
    parentOf("fire_and_forget");

    await aegis_workflow({ workflow_id: "wf-1", input: {} });

    expect(childTold()).toBeTruthy();
    expect(groupMocks.startChild).toHaveBeenCalledWith(
      "aegis_workflow",
      expect.objectContaining({
        workflowId: childTold(),
        parentClosePolicy: "ABANDON",
        cancellationType: "WAIT_CANCELLATION_COMPLETED",
      }),
    );
  });

  // Temporal compares a child's id on replay: a visit made on an older worker
  // keeps the id its history holds.
  it.each([
    ["blocking" as const, groupMocks.executeChild],
    ["fire_and_forget" as const, groupMocks.startChild],
  ])(
    "replays a %s child of an older worker under its old id",
    async (mode, start) => {
      patchModel.passedBefore.add("child-run-id:CHILD:1");
      parentOf(mode);

      await aegis_workflow({ workflow_id: "wf-1", input: {} });

      expect(start).toHaveBeenCalledWith(
        "aegis_workflow",
        expect.objectContaining({
          workflowId: `child-workflow-${childTold()}`,
        }),
      );
    },
  );

  it("starts no child the orchestrator refused, and says why", async () => {
    parentOf("blocking");
    refusesTheChild();

    const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

    expect(groupMocks.executeChild).not.toHaveBeenCalled();
    expect(result.status).toBe("failed");
    expect(result.error).toContain("at most 3 deep");
  });

  // A child that may not start failed its state as one that ran and failed
  // does: the state's transitions take it (ADR-065 D5).
  it.each(["blocking" as const, "fire_and_forget" as const])(
    "takes the on_failure transition when a %s child is refused",
    async (mode) => {
      parentOf(mode, [
        { condition: "on_failure", target: "NOTIFY" },
        { condition: "on_success", target: "CHILD" },
      ]);
      refusesTheChild();

      const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

      expect(groupMocks.executeChild).not.toHaveBeenCalled();
      expect(groupMocks.startChild).not.toHaveBeenCalled();
      expect(result.status).toBe("completed");
      expect(result.final_state).toBe("NOTIFY");
      const failed = {
        status: "failed",
        error:
          "the subworkflow 'child-workflow' was not started: Sub-workflows run at most 3 deep",
      };
      expect(result.blackboard?.CHILD).toEqual(failed);
      // Only a child that is waited for has a result.
      expect(result.blackboard?.CHILD_result).toEqual(
        mode === "blocking" ? failed : undefined,
      );
    },
  );

  // An older worker ended the run here, and its history holds that end.
  it("ends the run as an older worker did when a child is refused", async () => {
    patchModel.passedBefore.add("subworkflow-refusal-taken:CHILD:1");
    parentOf("blocking", [{ condition: "on_failure", target: "NOTIFY" }]);
    refusesTheChild();

    const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

    expect(result.status).toBe("failed");
    expect(result.final_state).toBe("CHILD");
    expect(result.error).toBe("Sub-workflows run at most 3 deep");
  });

  // The orchestrator takes a run's events in order: one that a cancelled run
  // counted and never sent would hold back the event that ends its record.
  it("tells the child's end and its own, in order, when it is cancelled", async () => {
    parentOf("blocking");
    groupMocks.executeChild.mockImplementation(async () => {
      cancellationModel.rootCancelled = true;
      throw cancelled();
    });

    await expect(
      aegis_workflow({ workflow_id: "wf-1", input: {} }),
    ).rejects.toMatchObject({ name: "CancelledFailure" });

    expect(told.map((event) => event.event_type).slice(-2)).toEqual([
      "SubworkflowFailed",
      "WorkflowExecutionCancelled",
    ]);
    expect(told.map((event) => event.temporal_sequence_number)).toEqual(
      told.map((_, index) => index + 1),
    );
  });

  // The orchestrator recorded the child when it was told of it. Nobody waits
  // for this one, and it never told anything itself, so without a word of its
  // parent its record would stay running.
  it("tells that a child nobody waits for never started, when a cancel came first", async () => {
    parentOf("fire_and_forget");
    groupMocks.startChild.mockImplementation(async () => {
      cancellationModel.rootCancelled = true;
      throw cancelled();
    });

    await expect(
      aegis_workflow({ workflow_id: "wf-1", input: {} }),
    ).rejects.toMatchObject({ name: "CancelledFailure" });

    expect(told.slice(-2)).toEqual([
      expect.objectContaining({
        event_type: "SubworkflowFailed",
        child_execution_id: childTold(),
      }),
      expect.objectContaining({ event_type: "WorkflowExecutionCancelled" }),
    ]);
    expect(told.map((event) => event.temporal_sequence_number)).toEqual(
      told.map((_, index) => index + 1),
    );
  });

  it("tells nothing of such a child when an older worker had ended the run", async () => {
    patchModel.passedBefore.add("subworkflow-not-started:CHILD:1");
    parentOf("fire_and_forget");
    groupMocks.startChild.mockImplementation(async () => {
      cancellationModel.rootCancelled = true;
      throw cancelled();
    });

    await expect(
      aegis_workflow({ workflow_id: "wf-1", input: {} }),
    ).rejects.toMatchObject({ name: "CancelledFailure" });

    const types = told.map((event) => event.event_type);
    expect(types).not.toContain("SubworkflowFailed");
    expect(types.at(-1)).toBe("WorkflowExecutionCancelled");
  });

  // An older worker sent nothing of the child from a cancelled run, and its
  // history holds no such event.
  it("tells only its own end when the child is an older worker's", async () => {
    patchModel.passedBefore.add("child-run-id:CHILD:1");
    parentOf("blocking");
    groupMocks.executeChild.mockImplementation(async () => {
      cancellationModel.rootCancelled = true;
      throw cancelled();
    });

    await expect(
      aegis_workflow({ workflow_id: "wf-1", input: {} }),
    ).rejects.toMatchObject({ name: "CancelledFailure" });

    const types = told.map((event) => event.event_type);
    expect(types).not.toContain("SubworkflowFailed");
    expect(types.at(-1)).toBe("WorkflowExecutionCancelled");
  });
});

describe("the ephemeral workspace of a cancelled run is destroyed (ADR-087 D4)", () => {
  const noticeHandler = () =>
    vi
      .mocked(setHandler)
      .mock.calls.find(
        ([signal]) => (signal as { signal?: string })?.signal === "concurrency",
      )?.[1] as (notice: Record<string, unknown>) => void;

  const cancelled = () =>
    Object.assign(new Error("Workflow cancelled"), {
      name: "CancelledFailure",
    });

  /** The volumes the orchestrator destroyed. */
  let destroyed: string[] = [];

  beforeEach(() => {
    for (const fn of Object.values(activityMocks)) fn.mockReset();
    groupMocks.startChild.mockReset();
    groupMocks.externalSignal.mockReset();
    vi.mocked(setHandler).mockClear();
    cancellationModel.rootCancelled = false;
    cancellationModel.nonCancellableDepth = 0;
    destroyed = [];
    activityMocks.publishEventActivity.mockResolvedValue(undefined);
    activityMocks.createEphemeralWorkspaceActivity.mockResolvedValue({
      volume_id: "vol-1",
      remote_path: "/remote/vol-1",
    });
    activityMocks.destroyWorkspaceVolumeActivity.mockImplementation(
      async (req: { volume_id: string }) => {
        if (
          cancellationModel.rootCancelled &&
          cancellationModel.nonCancellableDepth === 0
        ) {
          throw cancelled();
        }
        destroyed.push(req.volume_id);
      },
    );
  });

  afterEach(() => {
    cancellationModel.rootCancelled = false;
  });

  it("destroys the workspace of a run cancelled during a step, outside the cancelled scope", async () => {
    activityMocks.fetchWorkflowDefinition.mockResolvedValue({
      ...baseDefinition({
        BUILD: {
          kind: "ContainerRun",
          container_run_name: "build",
          container_run_image: "node:22",
          container_run_command: ["true"],
          transitions: [],
        },
      }),
      spec_storage: { workspace: { storage_class: "ephemeral" } },
    });
    activityMocks.executeContainerRunActivity.mockImplementation(async () => {
      cancellationModel.rootCancelled = true;
      throw cancelled();
    });

    await aegis_workflow({ workflow_id: "wf-1", input: {} }).catch(
      () => undefined,
    );

    expect(destroyed).toEqual(["vol-1"]);
  });

  // Temporal refuses what a cancelled run asks for inside its own scope, so
  // the run's end was never told: its record stayed running and its step's
  // container ran on to its limit (zaru ITEM-1984).
  // A cancellation an older worker had already finished is replayed as it was.
  it.each([
    ["on this worker", false, ["WorkflowExecutionCancelled"]],
    ["already ended on an older worker", true, []],
  ])("tells the end of a run cancelled %s", async (_, passed, end) => {
    if (passed) patchModel.passedBefore.add("cancelled-run-told");
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(
      baseDefinition({
        BUILD: {
          kind: "ContainerRun",
          container_run_name: "build",
          container_run_image: "node:22",
          container_run_command: ["true"],
          transitions: [],
        },
      }),
    );
    const told: string[] = [];
    const numbers: number[] = [];
    activityMocks.publishEventActivity.mockImplementation(
      async (event: {
        event_type: string;
        temporal_sequence_number: number;
      }) => {
        if (
          cancellationModel.rootCancelled &&
          cancellationModel.nonCancellableDepth === 0
        ) {
          throw cancelled();
        }
        told.push(event.event_type);
        numbers.push(event.temporal_sequence_number);
      },
    );
    activityMocks.executeContainerRunActivity.mockImplementation(async () => {
      cancellationModel.rootCancelled = true;
      throw cancelled();
    });

    await expect(
      aegis_workflow({ workflow_id: "wf-1", input: {} }),
    ).rejects.toMatchObject({ name: "CancelledFailure" });
    patchModel.passedBefore.clear();

    const ends = told.filter((event) => event.startsWith("WorkflowExecution"));
    expect(ends).toEqual(["WorkflowExecutionStarted", ...end]);
    // The orchestrator refuses an event whose number is ahead of the last one
    // it took, so a number given to an event that is never sent would leave
    // the run's record running (ITEM-565).
    expect(numbers).toEqual(numbers.map((_number, index) => index + 1));
  });

  // Temporal replays a run on the worker that takes it over and compares what
  // it asks for with its history. A run an older worker began sends its events
  // in their own scope, and one refused there has used its number up; it goes
  // on so to its end. Otherwise it would stand still after a deploy.
  it.each([
    ["this worker", false, true, []],
    ["an older worker", true, false, ["WorkflowExecutionFailed"]],
  ])(
    "keeps to the way %s sends events when it began the run",
    async (_, begunBefore, outlives, refused) => {
      const mark = "events-outlive-cancellation";
      if (begunBefore) patchModel.passedBefore.add(mark);
      const asked: string[] = [];
      patchModel.asked = (each) => asked.push(each);
      activityMocks.fetchWorkflowDefinition.mockResolvedValue(
        baseDefinition({
          BUILD: {
            kind: "ContainerRun",
            container_run_name: "build",
            container_run_image: "node:22",
            container_run_command: ["true"],
            transitions: [],
          },
        }),
      );
      const shielded: boolean[] = [];
      const refusals: string[] = [];
      activityMocks.publishEventActivity.mockImplementation(
        async (event: { event_type: string }) => {
          const shield = cancellationModel.nonCancellableDepth > 0;
          if (!cancellationModel.rootCancelled) shielded.push(shield);
          else if (!shield) {
            refusals.push(event.event_type);
            throw cancelled();
          }
        },
      );
      activityMocks.executeContainerRunActivity.mockImplementation(async () => {
        cancellationModel.rootCancelled = true;
        throw cancelled();
      });

      await expect(
        aegis_workflow({ workflow_id: "wf-1", input: {} }),
      ).rejects.toMatchObject({ name: "CancelledFailure" });
      patchModel.passedBefore.clear();
      patchModel.asked = undefined;

      expect(new Set(shielded)).toEqual(new Set([outlives]));
      expect(refusals).toEqual(refused);
      // Asked once, before the run's first event: a run is one or the other.
      expect(asked.filter((each) => each === mark)).toHaveLength(1);
      expect(asked[0]).toBe(mark);
    },
  );

  it("destroys the workspace of a run superseded while it waits for its group", async () => {
    activityMocks.fetchWorkflowDefinition.mockResolvedValue({
      ...baseDefinition({
        BUILD: {
          kind: "ContainerRun",
          container_run_name: "build",
          container_run_image: "node:22",
          container_run_command: ["true"],
          transitions: [],
        },
      }),
      concurrency: { group: "deploy-staging" },
      spec_storage: { workspace: { storage_class: "ephemeral" } },
    });
    groupMocks.startChild.mockImplementation(async () => {
      noticeHandler()({
        group: "deploy-staging",
        kind: "superseded",
        by: "exec-3",
      });
    });

    const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

    expect(result.status).toBe("cancelled");
    expect(destroyed).toEqual(["vol-1"]);
    expect(activityMocks.executeContainerRunActivity).not.toHaveBeenCalled();
  });

  it("destroys the workspace once on a run that completes", async () => {
    activityMocks.fetchWorkflowDefinition.mockResolvedValue({
      ...baseDefinition({
        BUILD: {
          kind: "ContainerRun",
          container_run_name: "build",
          container_run_image: "node:22",
          container_run_command: ["true"],
          transitions: [],
        },
      }),
      spec_storage: { workspace: { storage_class: "ephemeral" } },
    });
    activityMocks.executeContainerRunActivity.mockResolvedValue({
      exit_code: 0,
      stdout: "",
      stderr: "",
      duration_ms: 1,
      attempts: 1,
    });

    const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

    expect(result.status).toBe("completed");
    expect(destroyed).toEqual(["vol-1"]);
  });
});

// AEGIS ADR-050 (`spec.storage.shared_volumes`): each ephemeral shared
// volume a workflow declares is created for its run before any state runs,
// every step naming it mounts that one volume, so a later step reads what an
// earlier one wrote, and each is destroyed once when the run ends. The
// worker never created them, so a step naming one mounted nothing.
describe("a run's shared volumes are created, mounted by name and destroyed (ADR-050)", () => {
  /** The volumes the orchestrator destroyed. */
  let destroyed: string[] = [];

  beforeEach(() => {
    for (const fn of Object.values(activityMocks)) fn.mockReset();
    vi.mocked(setHandler).mockClear();
    cancellationModel.rootCancelled = false;
    cancellationModel.nonCancellableDepth = 0;
    destroyed = [];
    activityMocks.publishEventActivity.mockResolvedValue(undefined);
    let created = 0;
    activityMocks.createEphemeralWorkspaceActivity.mockImplementation(
      async () => {
        created += 1;
        return {
          volume_id: `vol-${created}`,
          remote_path: `/remote/vol-${created}`,
        };
      },
    );
    activityMocks.destroyWorkspaceVolumeActivity.mockImplementation(
      async (req: { volume_id: string }) => {
        destroyed.push(req.volume_id);
      },
    );
  });

  /** A step writing the test tools to `deps`, then one reading them. */
  const twoSteps = (): TemporalWorkflowDefinition => ({
    ...baseDefinition(
      {
        TOOLS: {
          kind: "ContainerRun",
          container_run_name: "tools",
          container_run_image: "python:3.12",
          container_run_command: [
            "pip",
            "install",
            "--target",
            "/deps",
            "pytest",
          ],
          container_run_volumes: [
            { name: "deps", mount_path: "/deps", read_only: false },
            { name: "run-out", mount_path: "/out", read_only: false },
          ],
          transitions: [{ condition: "on_success", target: "SMOKE" }],
        },
        SMOKE: {
          kind: "ContainerRun",
          container_run_name: "smoke",
          container_run_image: "python:3.12",
          container_run_command: ["python", "-m", "pytest"],
          container_run_volumes: [
            { name: "deps", mount_path: "/deps", read_only: true },
            { name: "run-out", mount_path: "/out", read_only: false },
          ],
          transitions: [],
        },
      },
      "TOOLS",
    ),
    spec_storage: {
      shared_volumes: [
        {
          name: "run-out",
          storage_class: "ephemeral",
          size_limit_bytes: 2147483648,
        },
        { name: "deps", storage_class: "ephemeral" },
      ],
    },
  });

  const exited = (exit_code: number) => ({
    exit_code,
    stdout: "",
    stderr: "",
    duration_ms: 1,
    attempts: 1,
  });

  it("creates each shared volume once before any step and mounts it by name in every step", async () => {
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(twoSteps());
    activityMocks.executeContainerRunActivity.mockResolvedValue(exited(0));

    const result = await aegis_workflow({
      workflow_id: "wf-1",
      input: {},
      // A caller's blackboard never names the run's volumes.
      blackboard: { "run-out_volume_id": "vol-not-the-runs" },
    });

    expect(result.status).toBe("completed");
    const created = activityMocks.createEphemeralWorkspaceActivity.mock;
    expect(created.calls.map(([req]) => req)).toEqual([
      expect.objectContaining({
        tenant_id: "local",
        ttl_hours: 24,
        size_limit_mb: 2048,
      }),
      expect.objectContaining({
        tenant_id: "local",
        ttl_hours: 24,
        size_limit_mb: 512,
      }),
    ]);
    const ran = activityMocks.executeContainerRunActivity.mock;
    expect(Math.max(...created.invocationCallOrder)).toBeLessThan(
      Math.min(...ran.invocationCallOrder),
    );
    expect(ran.calls.map(([req]) => req.volumes)).toEqual([
      [
        { name: "vol-2", mount_path: "/deps", read_only: false },
        { name: "vol-1", mount_path: "/out", read_only: false },
      ],
      [
        { name: "vol-2", mount_path: "/deps", read_only: true },
        { name: "vol-1", mount_path: "/out", read_only: false },
      ],
    ]);
    expect(destroyed).toEqual(["vol-1", "vol-2"]);
  });

  it("mounts them by name in every step of a ParallelContainerRun, and leaves the run's repository as named", async () => {
    const definition = twoSteps();
    definition.states = {
      TOOLS: {
        kind: "ParallelContainerRun",
        parallel_container_steps: [
          {
            name: "unit",
            image: "python:3.12",
            command: ["pytest", "unit"],
            volumes: [
              { name: "deps", mount_path: "/deps", read_only: true },
              { name: "run-out", mount_path: "/out", read_only: false },
            ],
          },
          {
            name: "lint",
            image: "python:3.12",
            command: ["ruff", "check"],
            volumes: [
              { name: "repository", mount_path: "/src", read_only: true },
              { name: "tree", mount_path: "/workspace", read_only: true },
            ],
          },
          { name: "none", image: "python:3.12", command: ["true"] },
        ],
        transitions: [],
      },
    };
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(definition);
    activityMocks.executeParallelContainerRunActivity.mockResolvedValue({
      results: ["unit", "lint", "none"].map((name) => ({
        name,
        ...exited(0),
      })),
      overall_success: true,
      succeeded: 3,
      failed: 0,
      completion: "all_succeed",
    });

    const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

    expect(result.status).toBe("completed");
    const { steps } =
      activityMocks.executeParallelContainerRunActivity.mock.calls[0][0];
    expect(
      steps.map((step: { volumes?: unknown[] }) => step.volumes ?? []),
    ).toEqual([
      [
        { name: "vol-2", mount_path: "/deps", read_only: true },
        { name: "vol-1", mount_path: "/out", read_only: false },
      ],
      [
        { name: "repository", mount_path: "/src", read_only: true },
        { name: "tree", mount_path: "/workspace", read_only: true },
      ],
      [],
    ]);
  });

  it("destroys every shared volume once when a step fails", async () => {
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(twoSteps());
    activityMocks.executeContainerRunActivity.mockResolvedValue(exited(1));

    const result = await aegis_workflow({ workflow_id: "wf-1", input: {} });

    expect(result.status).toBe("failed");
    expect(activityMocks.executeContainerRunActivity).toHaveBeenCalledTimes(1);
    expect(destroyed).toEqual(["vol-1", "vol-2"]);
  });
});

// AEGIS ADR-087 D2 (aegis-architecture ITEM-104): the intent-to-execution
// pipeline as the orchestrator sends `builtin-intent-to-execution` to the
// worker: WRITE_CODE, VALIDATE_CODE (a custom `valid` route to EXECUTE_CODE,
// back to WRITE_CODE otherwise), EXECUTE_CODE, a runtime error written again
// twice through RUNTIME_ERROR and RETRY_AFTER_RUNTIME_ERROR_1 and _2, and the
// terminal WRITE_FAILED and EXECUTION_FAILED that say `outcome: failed`. A
// success, a validator retry, a visit-limit termination, a runtime retry and
// both failure ends.
describe("the intent-to-execution pipeline (ADR-087 D2)", () => {
  const pipeline = (): TemporalWorkflowDefinition => ({
    ...baseDefinition(
      {
        WRITE_CODE: {
          kind: "Agent",
          agent: "aegis-python-executor-agent",
          input: "write /workspace/solution.py",
          max_state_visits: 3,
          transitions: [
            { condition: "on_success", target: "VALIDATE_CODE" },
            { condition: "on_failure", target: "WRITE_FAILED" },
          ],
        },
        VALIDATE_CODE: {
          kind: "Agent",
          agent: "aegis-code-validator-agent",
          input: "validate /workspace/solution.py",
          max_state_visits: 3,
          transitions: [
            {
              condition: "custom",
              expression: "state_output.output.valid",
              target: "EXECUTE_CODE",
            },
            { condition: "on_success", target: "WRITE_CODE" },
            { condition: "on_failure", target: "WRITE_FAILED" },
          ],
        },
        EXECUTE_CODE: {
          kind: "ContainerRun",
          max_state_visits: 3,
          container_run_name: "execute-user-code",
          container_run_image: "python:3.12-slim",
          container_run_command: ["python3", "-s", "/workspace/solution.py"],
          container_run_env: { INTENT_INPUTS: '{"a":1,"b":1}' },
          output_handler: {
            type: "agent",
            agent_id: "aegis-output-formatter-agent",
            required: true,
          } as any,
          transitions: [
            { condition: "exit_code_non_zero", target: "RUNTIME_ERROR" },
          ],
        },
        RUNTIME_ERROR: {
          kind: "Action",
          action: "update_blackboard",
          args: {
            runtime_exit_code: "{{blackboard.EXECUTE_CODE.output.exit_code}}",
          },
          transitions: [
            {
              condition: "custom",
              expression: "blackboard.RETRY_AFTER_RUNTIME_ERROR_2",
              target: "EXECUTION_FAILED",
            },
            {
              condition: "custom",
              expression: "blackboard.RETRY_AFTER_RUNTIME_ERROR_1",
              target: "RETRY_AFTER_RUNTIME_ERROR_2",
            },
            { condition: "always", target: "RETRY_AFTER_RUNTIME_ERROR_1" },
          ],
        },
        RETRY_AFTER_RUNTIME_ERROR_1: {
          kind: "Action",
          action: "update_blackboard",
          args: { runtime_retries: "1" },
          transitions: [{ condition: "on_success", target: "WRITE_CODE" }],
        },
        RETRY_AFTER_RUNTIME_ERROR_2: {
          kind: "Action",
          action: "update_blackboard",
          args: { runtime_retries: "2" },
          transitions: [{ condition: "on_success", target: "WRITE_CODE" }],
        },
        WRITE_FAILED: {
          kind: "Action",
          action: "update_blackboard",
          args: { failed_at: "WRITE_CODE" },
          outcome: "failed",
          transitions: [],
        },
        EXECUTION_FAILED: {
          kind: "Action",
          action: "update_blackboard",
          args: { failed_at: "EXECUTE_CODE" },
          outcome: "failed",
          transitions: [],
        },
      },
      "WRITE_CODE",
    ),
    max_total_transitions: 20,
    spec_storage: { workspace: { storage_class: "ephemeral" } },
  });

  /** The validator's verdicts, in order; the last repeats. */
  let verdicts: boolean[] = [];
  /** Whether WRITE_CODE's agent fails. */
  let writeFails = false;
  /** The agents run, in order. */
  let ran: string[] = [];

  beforeEach(() => {
    for (const fn of Object.values(activityMocks)) fn.mockReset();
    for (const fn of Object.values(terminalActivityMocks)) fn.mockReset();
    executeAgentRpcMock.mockReset();
    verdicts = [true];
    writeFails = false;
    ran = [];
    activityMocks.publishEventActivity.mockResolvedValue(undefined);
    activityMocks.createEphemeralWorkspaceActivity.mockResolvedValue({
      volume_id: "vol-1",
      remote_path: "/remote/vol-1",
    });
    activityMocks.destroyWorkspaceVolumeActivity.mockResolvedValue(undefined);
    activityMocks.executeOutputHandlerActivity.mockResolvedValue("2");
    activityMocks.fetchWorkflowDefinition.mockResolvedValue(pipeline());
    activityMocks.executeAgentActivity.mockImplementation(
      async (req: { agentId: string }) => {
        ran.push(req.agentId);
        if (req.agentId === "aegis-code-validator-agent") {
          const valid = verdicts.length > 1 ? verdicts.shift()! : verdicts[0];
          return {
            status: "completed",
            output: { valid, summary: valid ? "ok" : "inputs are literals" },
            iterations: 1,
          };
        }
        if (writeFails) {
          return { status: "failed", error: "fs.write refused", iterations: 1 };
        }
        return { status: "completed", output: "written", iterations: 1 };
      },
    );
    activityMocks.executeContainerRunActivity.mockResolvedValue({
      exit_code: 0,
      stdout: "2\n",
      stderr: "",
      duration_ms: 5,
      attempts: 1,
    });
  });

  const run = () =>
    aegis_workflow({
      workflow_id: "builtin-intent-to-execution",
      input: { inputs: { a: 1, b: 1 } },
      intent: "add a and b",
    });

  it("completes a run whose code is written, validated and executed, with the formatted result", async () => {
    const result = await run();

    expect(result.status).toBe("completed");
    // ADR-087 D2 names no terminal success state: no transition of
    // EXECUTE_CODE takes an exit 0, so the run ends after it with no next
    // state (aegis-architecture ITEM-179).
    expect(result.final_state).toBeUndefined();
    expect(ran).toEqual([
      "aegis-python-executor-agent",
      "aegis-code-validator-agent",
    ]);
    expect(result.blackboard?.EXECUTE_CODE?.output?.stdout).toBe("2");
    expect(activityMocks.destroyWorkspaceVolumeActivity).toHaveBeenCalledTimes(
      1,
    );
  });

  it("returns to WRITE_CODE when the validator refuses the code, then completes", async () => {
    verdicts = [false, true];

    const result = await run();

    expect(result.status).toBe("completed");
    expect(ran).toEqual([
      "aegis-python-executor-agent",
      "aegis-code-validator-agent",
      "aegis-python-executor-agent",
      "aegis-code-validator-agent",
    ]);
    expect(activityMocks.executeContainerRunActivity).toHaveBeenCalledTimes(1);
  });

  it("ends the run failed when the validator never accepts and WRITE_CODE reaches its visit limit", async () => {
    verdicts = [false];

    const result = await run();

    expect(result.status).toBe("failed");
    expect(result.output?.error).toContain(
      'State "WRITE_CODE" exceeded max_state_visits limit of 3',
    );
    expect(activityMocks.executeContainerRunActivity).not.toHaveBeenCalled();
    expect(activityMocks.publishEventActivity).not.toHaveBeenCalledWith(
      expect.objectContaining({ event_type: "WorkflowExecutionCompleted" }),
    );
    expect(activityMocks.destroyWorkspaceVolumeActivity).toHaveBeenCalledTimes(
      1,
    );
  });

  it("ends the run failed in WRITE_FAILED when the code cannot be written", async () => {
    writeFails = true;

    const result = await run();

    expect(result.status).toBe("failed");
    expect(result.final_state).toBe("WRITE_FAILED");
    expect(result.error).toContain("which says outcome: failed");
    expect(activityMocks.executeContainerRunActivity).not.toHaveBeenCalled();
    expect(activityMocks.publishEventActivity).toHaveBeenCalledWith(
      expect.objectContaining({ event_type: "WorkflowExecutionFailed" }),
    );
    expect(activityMocks.publishEventActivity).not.toHaveBeenCalledWith(
      expect.objectContaining({ event_type: "WorkflowExecutionCompleted" }),
    );
  });

  it("writes the code again after a runtime error, twice, then ends the run failed in EXECUTION_FAILED", async () => {
    activityMocks.executeContainerRunActivity.mockResolvedValue({
      exit_code: 1,
      stdout: "",
      stderr: "KeyError: 'a'",
      duration_ms: 5,
      attempts: 1,
    });

    const result = await run();

    expect(result.status).toBe("failed");
    expect(result.final_state).toBe("EXECUTION_FAILED");
    expect(result.error).toContain("which says outcome: failed");
    expect(ran).toEqual([
      "aegis-python-executor-agent",
      "aegis-code-validator-agent",
      "aegis-python-executor-agent",
      "aegis-code-validator-agent",
      "aegis-python-executor-agent",
      "aegis-code-validator-agent",
    ]);
    expect(activityMocks.executeContainerRunActivity).toHaveBeenCalledTimes(3);
    expect(activityMocks.publishEventActivity).not.toHaveBeenCalledWith(
      expect.objectContaining({ event_type: "WorkflowExecutionCompleted" }),
    );
  });

  it("completes when the code written again after a runtime error exits 0", async () => {
    activityMocks.executeContainerRunActivity.mockResolvedValueOnce({
      exit_code: 1,
      stdout: "",
      stderr: "KeyError: 'a'",
      duration_ms: 5,
      attempts: 1,
    });

    const result = await run();

    expect(result.status).toBe("completed");
    expect(ran).toEqual([
      "aegis-python-executor-agent",
      "aegis-code-validator-agent",
      "aegis-python-executor-agent",
      "aegis-code-validator-agent",
    ]);
    expect(activityMocks.executeContainerRunActivity).toHaveBeenCalledTimes(2);
    expect(result.blackboard?.RETRY_AFTER_RUNTIME_ERROR_1).toBeDefined();
  });
});
