// SPDX-License-Identifier: AGPL-3.0-only
// Copyright 2026 100monkeys.ai
//
// The three steps of run.sh, each inside a worker image, against a real
// Temporal server:
//
//   record  the old image runs one aegis_workflow per case past its step, to
//           a Human gate, and writes the run's history. One of them is
//           cancelled there, and its history is written once it has ended.
//   replay  the new image replays each history as Temporal would when the new
//           worker takes the run over.
//   finish  the new image takes the same runs over: each gate sends its run
//           to the step a second time and then to its end, and the whole
//           history is replayed once more. One of them is cancelled instead.
//           It also starts runs of its own that have a child run, and looks
//           what becomes of the child when its run ends.
//
// The workflow code is the image's own. The activities are stand-ins, so no
// container, image build or host is touched: a replay reads an activity's
// recorded result and never runs it.
import { readFileSync, writeFileSync } from "node:fs";
import { createRequire } from "node:module";
import { Client, Connection } from "@temporalio/client";
import {
  DefaultLogger,
  NativeConnection,
  Runtime,
  Worker,
} from "@temporalio/worker";

const { historyToJSON } = createRequire(import.meta.url)(
  "@temporalio/common/lib/proto-utils",
);

const mode = process.argv[2];
const address = process.env.TEMPORAL_ADDRESS;
const work = process.env.WORK_DIR;
const TASK_QUEUE = "aegis-agents";
const TENANT = "tenant-replay-check";
const workflows = {
  workflowsPath: new URL("../dist/workflows/index.js", import.meta.url)
    .pathname,
  bundlerOptions: { ignoreModules: ["fs", "path", "os", "crypto"] },
};
const container = {
  kind: "ContainerRun",
  container_run_name: "step",
  container_run_image: "alpine:3.20",
  container_run_command: ["true"],
};

const containers = {
  kind: "ParallelContainerRun",
  parallel_container_steps: ["a", "b"].map((name) => ({
    name,
    image: "alpine:3.20",
    command: ["true"],
  })),
};
// A day: on Carbon a run waits here from one pipeline step to the next, and a
// step may wait hours for a server with room.
const gate = { kind: "Human", prompt: "Again?", timeout: "86400s" };
/** A step whose template is longer than the 256 KiB a template may have. */
const longTemplate = {
  ...container,
  container_run_command: [`{{! ${"x".repeat(256 * 1024)} }}true`],
};

/**
 * Each case: its step, and the activity a run makes once there. A state kind,
 * or a part of one that asks for steps of its own, has its case here: a kind
 * with none is not checked. A case that names `cancelled` is cancelled at its
 * first gate, before or after the new image takes the runs over. One that names
 * `inAll` has made its activity that often once it has ended.
 */
const CASES = {
  "image-build": {
    made: "runImageBuildActivity",
    step: {
      kind: "ImageBuild",
      image_build: {
        name: "app",
        source: { tree: "repos/app", revision: "1" },
        context: ".",
        file: "Dockerfile",
        destination: "app",
      },
    },
  },
  // An older worker sent its output twice with an event. The whole history
  // stays under the 4 MiB this check's own client takes.
  "loud-step": {
    made: "executeContainerRunActivity",
    step: { ...container, container_run_name: "loud" },
  },
  environment: {
    made: "executeContainerRunActivity",
    step: { ...container, environment: "production" },
  },
  services: {
    made: "startStateServicesActivity",
    step: {
      ...container,
      services: [{ name: "db", image: "alpine:3.20", ports: [5432] }],
    },
  },
  "workspace-and-group": {
    made: "createEphemeralWorkspaceActivity",
    storage: { workspace: { storage_class: "ephemeral" } },
    step: { ...container, concurrency: { group: "replay-check" } },
  },
  "parallel-containers": {
    made: "executeParallelContainerRunActivity",
    step: containers,
  },
  // The state may last longer than its bound for these.
  "cache-and-artifacts": {
    made: "executeContainerRunActivity",
    step: {
      ...container,
      cache: { key: "cache-1", paths: ["/cache"] },
      artifacts: { name: "report", paths: ["/report"] },
    },
  },
  // Steps that run side by side, before its first gate and again after it, so
  // the new image both repeats the old one's order and makes its own.
  "side-by-side": {
    made: "executeContainerRunActivity",
    states: {
      STEP: { kind: "Action", action: "update_blackboard", transitions: [] },
      LEFT: { ...container, needs: ["STEP"], transitions: [] },
      RIGHT: { ...containers, needs: ["STEP"], transitions: [] },
      GATE: { ...gate, needs: ["LEFT", "RIGHT"], transitions: [] },
      LEFT_AGAIN: { ...container, needs: ["GATE"], transitions: [] },
      RIGHT_AGAIN: { ...containers, needs: ["GATE"], transitions: [] },
      GATE_AGAIN: {
        ...gate,
        needs: ["LEFT_AGAIN", "RIGHT_AGAIN"],
        transitions: [],
      },
    },
  },
  // The old image takes the template, and the new one repeats that step from
  // the history. The same template after the gates ends the run before its step.
  "long-template": {
    made: "executeContainerRunActivity",
    inAll: 1,
    states: {
      STEP: {
        ...longTemplate,
        transitions: [{ condition: "always", target: "GATE" }],
      },
      GATE: {
        ...gate,
        transitions: [
          { condition: "input_equals", value: "again", target: "GATE_AGAIN" },
        ],
      },
      GATE_AGAIN: {
        ...gate,
        transitions: [
          { condition: "input_equals", value: "done", target: "STEP_AGAIN" },
        ],
      },
      STEP_AGAIN: { ...longTemplate, transitions: [] },
    },
  },
  agent: {
    made: "executeAgentActivity",
    step: {
      kind: "Agent",
      agent: "writer",
      input: "Write.",
      judges: [{ agent_id: "judge", weight: 1 }],
    },
  },
  "parallel-agents": {
    made: "executeParallelAgentsActivity",
    step: {
      kind: "ParallelAgents",
      agents: [{ agent: "writer", input: "Write." }],
      consensus: { strategy: "majority" },
    },
  },
  subworkflow: {
    made: "aegis_workflow",
    step: { kind: "Subworkflow", subworkflow_id: "child" },
  },
  "approved-action": {
    made: "awaitHostActionApprovalActivity",
    step: { kind: "Action", action: "edge_fleet_invoke", args: {} },
  },
  "cancelled-before": {
    made: "createEphemeralWorkspaceActivity",
    storage: { workspace: { storage_class: "ephemeral" } },
    concurrency: { group: "replay-check-cancelled-before" },
    step: container,
    cancelled: "before",
  },
  "cancelled-after": {
    made: "executeContainerRunActivity",
    concurrency: { group: "replay-check-cancelled-after" },
    step: container,
    cancelled: "after",
  },
};

/** What a Subworkflow's child runs. */
const CHILD = {
  workflow_id: "child",
  tenant_id: TENANT,
  name: "child",
  version: "1.0.0",
  initial_state: "END",
  context: {},
  states: {
    END: { kind: "Action", action: "update_blackboard", transitions: [] },
  },
};

/** A child that waits at a gate until somebody ends it. */
const WAITING_CHILD = {
  ...CHILD,
  workflow_id: "waiting-child",
  name: "waiting-child",
  initial_state: "GATE",
  states: { GATE: { ...gate, transitions: [] } },
};

/**
 * Runs the new image starts itself, each with a child that waits (AEGIS
 * ADR-065, D7). The unit tests replace Temporal, so only here does a cancel
 * travel to a child. `goesOn` has the run wait at a gate of its own after it
 * started the child, `cancelled` has it cancelled then, and `run` and `child`
 * are how the two stand afterwards. A run that reaches its own time limit ends
 * COMPLETED for Temporal: its answer says that it failed.
 */
const PARENTS = {
  "cancelled-waiting-for-child": {
    mode: "blocking",
    cancelled: true,
    run: "CANCELLED",
    child: "CANCELLED",
  },
  "cancelled-not-waiting": {
    mode: "fire_and_forget",
    goesOn: true,
    cancelled: true,
    run: "CANCELLED",
    child: "CANCELLED",
  },
  "out-of-time-not-waiting": {
    mode: "fire_and_forget",
    goesOn: true,
    timeout: "30s",
    run: "COMPLETED",
    child: "CANCELLED",
  },
  "ended-not-waiting": {
    mode: "fire_and_forget",
    run: "COMPLETED",
    child: "RUNNING",
  },
};

const parentOf = (name) => ({
  ...CHILD,
  workflow_id: name,
  name,
  initial_state: "START",
  ...(PARENTS[name].timeout ? { timeout: PARENTS[name].timeout } : {}),
  states: {
    START: {
      kind: "Subworkflow",
      subworkflow_id: "waiting-child",
      subworkflow_mode: PARENTS[name].mode,
      transitions: PARENTS[name].goesOn
        ? [{ condition: "always", target: "GATE" }]
        : [],
    },
    ...(PARENTS[name].goesOn ? { GATE: { ...gate, transitions: [] } } : {}),
  },
});

const definitionOf = (name) => ({
  workflow_id: name,
  tenant_id: TENANT,
  name,
  version: "1.0.0",
  initial_state: "STEP",
  context: {},
  ...(CASES[name].storage ? { spec_storage: CASES[name].storage } : {}),
  ...(CASES[name].concurrency ? { concurrency: CASES[name].concurrency } : {}),
  states: CASES[name].states ?? {
    STEP: {
      ...CASES[name].step,
      transitions: [{ condition: "always", target: "GATE" }],
    },
    GATE: {
      ...gate,
      transitions: [
        { condition: "input_equals", value: "again", target: "STEP" },
        { condition: "input_equals", value: "done", target: "END" },
      ],
    },
    END: { kind: "Action", action: "update_blackboard", transitions: [] },
  },
});

const activities = {
  publishEventActivity: async () => undefined,
  fetchWorkflowDefinition: async (name) => {
    if (name === "child") return CHILD;
    if (name === "waiting-child") return WAITING_CHILD;
    return name in PARENTS ? parentOf(name) : definitionOf(name);
  },
  runImageBuildActivity: async () => ({
    outcome: "built",
    image: `ghcr.io/x/app@sha256:${"a".repeat(64)}`,
    node_id: "node-1",
    duration_ms: 1,
    log: "",
  }),
  runHostActionActivity: async ({ action }) =>
    action === "edge_fleet_invoke"
      ? {
          ok: false,
          result_json: '{"approval_pending":{"approval_id":"approval-1"}}',
        }
      : { ok: true, result_json: "{}" },
  awaitHostActionApprovalActivity: async () => ({
    ok: true,
    result_json: "{}",
  }),
  createEphemeralWorkspaceActivity: async () => ({
    volume_id: "volume-1",
    remote_path: "/volume-1",
  }),
  destroyWorkspaceVolumeActivity: async () => undefined,
  executeParallelContainerRunActivity: async ({ steps }) => ({
    results: steps.map(({ name }) => ({
      name,
      exit_code: 0,
      stdout: "",
      stderr: "",
      duration_ms: 1,
    })),
    completion: "all_succeed",
    overall_success: true,
    succeeded: steps.length,
    failed: 0,
  }),
  agentRunLimitSecondsActivity: async () => 600,
  executeAgentActivity: async () => ({
    status: "completed",
    output: "Written.",
    execution_id: "execution-1",
  }),
  validateOutputActivity: async () => ({ score: 1, binary_valid: true }),
  storeTrajectoryPatternActivity: async () => undefined,
  executeParallelAgentsActivity: async () => ({
    status: "completed",
    final_score: 1,
  }),
  executeContainerRunActivity: async ({ name }) => ({
    exit_code: 0,
    stdout: name === "loud" ? "─".repeat(100_000) : "",
    stderr: "",
    duration_ms: 1,
    attempts: 1,
  }),
  startStateServicesActivity: async () => ({ services: [] }),
  stopStateServicesActivity: async () => ({ removed: 1 }),
  chooseBuildHostActivity: async () => ({ task_queue: TASK_QUEUE }),
  chooseStateNodeActivity: async () => ({}),
  takeStepRoomActivity: async () => ({}),
  giveBackStepRoomActivity: async () => undefined,
};

const pause = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

/** Asks `read` once a second until it answers, for at most a minute. */
async function until(what, read) {
  for (let i = 0; i < 60; i++) {
    const answer = await read();
    if (answer) return answer;
    await pause(1000);
  }
  throw new Error(`${what}: not within 60 s`);
}

/** How often the run asked for the activity, or started the child, `name`. */
const count = (history, name) =>
  history.events.filter(
    (e) =>
      e.activityTaskScheduledEventAttributes?.activityType?.name === name ||
      e.startChildWorkflowExecutionInitiatedEventAttributes?.workflowType
        ?.name === name,
  ).length;
const gates = (history) =>
  history.events.filter((e) => {
    const input = e.activityTaskScheduledEventAttributes?.input?.payloads?.[0];
    return (
      input &&
      Buffer.from(input.data).toString("utf8").includes("HumanInputRequested")
    );
  }).length;

/** The run's history once its `n`th gate waits: posted, and nothing of it still going. */
const atGate = (handle, n) =>
  until(`${handle.workflowId} at gate ${n}`, async () => {
    const history = await handle.fetchHistory();
    if (gates(history) < n) return undefined;
    await pause(2000);
    const later = await handle.fetchHistory();
    const same = later.events.length === history.events.length;
    return same && later.events.at(-1).timerStartedEventAttributes
      ? later
      : undefined;
  });

/** The run's status once it has ended. */
const ended = (handle) =>
  until(`${handle.workflowId} to end`, async () => {
    const now = (await handle.describe()).status.name;
    return now === "RUNNING" ? undefined : now;
  });

/** The id of the child run that the run has started. */
const childOf = (handle) =>
  until(`${handle.workflowId} to start its child`, async () => {
    const { events } = await handle.fetchHistory();
    const started = events.find(
      (e) => e.childWorkflowExecutionStartedEventAttributes,
    );
    return started?.childWorkflowExecutionStartedEventAttributes
      .workflowExecution.workflowId;
  });

/** Starts the run `name` of PARENTS; answers what is wrong with its end, or nothing. */
async function endOfChild(runs, name) {
  const expected = PARENTS[name];
  const handle = await runs.start("aegis_workflow", {
    taskQueue: TASK_QUEUE,
    workflowId: id(name),
    args: [{ workflow_id: name, input: {}, tenant_id: TENANT }],
  });
  const child = runs.getHandle(await childOf(handle));
  await atGate(child, 1);
  if (expected.cancelled) {
    if (expected.goesOn) await atGate(handle, 1);
    await handle.cancel();
  }
  const run = await ended(handle);
  if (run !== expected.run) return `the run ended ${run}`;
  if (expected.child === "RUNNING") {
    await pause(3000);
    const now = (await child.describe()).status.name;
    if (now !== "RUNNING") return `its child ended ${now} with it`;
    // It is then cancelled by its own id.
    await child.cancel();
  }
  const end = await ended(child);
  return end === "CANCELLED" ? undefined : `its child ended ${end}`;
}

async function withWorkers(run) {
  const native = await until("the Temporal server", () =>
    NativeConnection.connect({ address }).catch(() => undefined),
  );
  const client = new Client({ connection: await Connection.connect({ address }) });
  const queue = (taskQueue, own = {}) =>
    Worker.create({ connection: native, taskQueue, activities, ...own });
  const main = await queue(TASK_QUEUE, workflows);
  const builds = await queue(`${TASK_QUEUE}@image-builds@${TENANT}`);
  await main.runUntil(builds.runUntil(run(client.workflow)));
}

/** Replays one history on this image's workflows; answers why it cannot, or nothing. */
const replay = (history, name) =>
  Worker.runReplayHistory(workflows, history, name).then(
    () => undefined,
    (error) => error.message.split("\n")[0],
  );

const failures = [];
function verdict(name, problem) {
  console.log(`${problem ? "RED  " : "GREEN"} ${mode} ${name}${problem ? `: ${problem}` : ""}`);
  if (problem) failures.push(name);
}

Runtime.install({ logger: new DefaultLogger("ERROR") });
const file = (name) => `${work}/${name}.json`;
const id = (name) => `replay-check-${name}`;

if (mode === "record") {
  await withWorkers(async (runs) => {
    for (const [name, { made, cancelled }] of Object.entries(CASES)) {
      const handle = await runs.start("aegis_workflow", {
        taskQueue: TASK_QUEUE,
        workflowId: id(name),
        args: [{ workflow_id: name, input: {}, tenant_id: TENANT }],
      });
      let history = await atGate(handle, 1);
      const times = count(history, made);
      let problem =
        times === 1
          ? undefined
          : `the old run made ${made} ${times} times, not once`;
      if (cancelled === "before") {
        await handle.cancel();
        const status = await ended(handle);
        if (status !== "CANCELLED") problem ??= `it ended ${status}`;
        history = await handle.fetchHistory();
      }
      writeFileSync(file(name), historyToJSON(history));
      verdict(name, problem);
    }
  });
} else if (mode === "replay") {
  for (const name of Object.keys(CASES)) {
    verdict(name, await replay(JSON.parse(readFileSync(file(name), "utf8")), id(name)));
  }
} else if (mode === "finish") {
  await withWorkers(async (runs) => {
    await Promise.all(
      Object.entries(CASES).map(async ([name, { cancelled, made, inAll }]) => {
        if (cancelled === "before") return;
        const handle = runs.getHandle(id(name));
        const end = cancelled === "after" ? "CANCELLED" : "COMPLETED";
        let problem;
        try {
          if (cancelled === "after") {
            await handle.cancel();
          } else {
            await handle.signal("humanInput", "again");
            await atGate(handle, 2);
            await handle.signal("humanInput", "done");
          }
          const status = await ended(handle);
          const whole = await handle.fetchHistory();
          const history = historyToJSON(whole);
          problem =
            status === end
              ? await replay(JSON.parse(history), id(name))
              : `it ended ${status}`;
          const times = count(whole, made);
          if (inAll !== undefined && times !== inAll) {
            problem ??= `it made ${made} ${times} times, not ${inAll}`;
          }
        } catch (error) {
          problem = `it stands still (${error.message})`;
        }
        verdict(name, problem);
      }),
    );
    await Promise.all(
      Object.keys(PARENTS).map(async (name) =>
        verdict(
          name,
          await endOfChild(runs, name).catch(
            (error) => `it stands still (${error.message})`,
          ),
        ),
      ),
    );
  });
} else {
  throw new Error("usage: check.mjs record|replay|finish");
}
process.exit(failures.length === 0 ? 0 : 1);
