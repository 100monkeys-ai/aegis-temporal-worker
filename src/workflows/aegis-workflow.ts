import * as workflow from "@temporalio/workflow";
import {
  proxyActivities,
  setHandler,
  defineSignal,
  condition,
  workflowInfo,
  uuid4,
  sleep,
  CancellationScope,
  isCancellation,
} from "@temporalio/workflow";
import type { ActivityProxyOptions } from "@temporalio/workflow";
import type {
  WorkflowResult,
  Blackboard,
  WorkflowState,
  TransitionRule,
  JudgeConfig,
  ContainerRunStateResult,
  BlackboardRepository,
  RepositoryAction,
  RunRepositoryEntry,
  HumanSignal,
  RunHostActionResponse,
  ContainerResources,
  ContainerVolumeMount,
  TemporalWorkflowDefinition,
  ImageBuildAnswer,
  StepCache,
} from "../types.js";
import * as activities from "../activities/index.js";
import type { PublishEventParams } from "../activities/event-activities.js";
import { RunGroups } from "./concurrency-group.js";
import { customTransitionTemplate } from "./custom-expression.js";
import { misfit } from "./output-schema.js";
import { MOST_FEEDBACK, RunTexts } from "./run-texts.js";
import {
  CACHE_KEY_HELPERS,
  MAX_TEXT_LENGTH,
  TemplateRefused,
  TemplateUse,
} from "./templates.js";
import type { TemplateHelpers } from "./templates.js";
import {
  buildHostQueue,
  buildHostWaitSeconds,
  builtImageQueues,
  recordBuiltImage,
  stateImageTexts,
  wasNeverTaken,
} from "./build-host.js";
import type { RunBuildHost } from "./build-host.js";
import {
  imageBuildTaskQueue,
  nodeOfTaskQueue,
  nodeTaskQueue,
} from "../placement.js";
import {
  fitted,
  jsonBytes,
  keptSteps,
  lastPart,
  MOST_SENT,
  once,
  SendingRoom,
} from "../step-outputs.js";
import type { JudgedStep, NextTask } from "../step-outputs.js";
import { ranOutOfTime, stepFilesSeconds } from "../step-time.js";

/** A step's cache, its keys rendered against the blackboard (AEGIS ADR-050,
 *  Update of 2026-12-21, E7 item 1). */
function renderStepCache(
  cache: StepCache | undefined,
  render: (text: string) => string,
): StepCache | undefined {
  if (!cache) return undefined;
  return {
    key: render(cache.key),
    restore_keys: (cache.restore_keys ?? []).map(render),
    paths: cache.paths,
  };
}

// Proxy activities
const agentActivities = proxyActivities<typeof activities>({
  startToCloseTimeout: "10 minutes",
  retry: {
    maximumAttempts: 3,
  },
});

/**
 * An error's message followed by each cause's message, joined by ": ". An
 * activity's failure reaches the workflow as "Activity task failed" with the
 * activity's own error as its cause, which is what a reader of the run's
 * events needs to see.
 */
function failureWithCauses(error: unknown): string {
  const messages: string[] = [];
  let current: unknown = error;
  while (current !== undefined && current !== null && messages.length < 10) {
    if (current instanceof Error) {
      if (current.message) messages.push(current.message);
      current = current.cause;
    } else {
      messages.push(String(current));
      break;
    }
  }
  return messages.join(": ");
}

/** The time the agent activity is given beyond its run's own limit. */
const AGENT_RUN_LIMIT_MARGIN_SECONDS = 60;

/** Without a heartbeat for this long, the agent activity is considered lost. */
const AGENT_RUN_HEARTBEAT_TIMEOUT = "2 minutes";

/** The agent's run limit, read before its run starts. */
const { agentRunLimitSecondsActivity } = proxyActivities<typeof activities>({
  startToCloseTimeout: "1 minute",
  retry: {
    maximumAttempts: 3,
  },
});

/**
 * The activity that runs an agent once (the activity's own guard): its limit
 * is the run's own limit plus a margin, it heartbeats while the run's stream
 * lives, and a retry after the run has begun starts no second run.
 */
function agentRunActivity(limitSeconds: number, terminal: boolean) {
  return proxyActivities<typeof activities>({
    startToCloseTimeout: `${limitSeconds + AGENT_RUN_LIMIT_MARGIN_SECONDS} seconds`,
    heartbeatTimeout: AGENT_RUN_HEARTBEAT_TIMEOUT,
    retry: {
      maximumAttempts: terminal ? 1 : 3,
    },
  }).executeAgentActivity;
}

/** The orchestrator's wait for a deploy run when the message names none. */
const DEPLOY_WAIT_TIMEOUT_SECONDS = 1800;

/** The time the deploy wait's activity is given beyond the wait's own timeout. */
const DEPLOY_WAIT_MARGIN_SECONDS = 120;

/**
 * The wait's timeout_seconds as the orchestrator reads it from the message: a
 * message whose first character is `{` is a JSON object that may name it;
 * any other message is a bare cut name with the default. A message the
 * orchestrator would refuse gets the default here; its refusal is the
 * orchestrator's.
 */
function deployWaitTimeoutSeconds(message: string | undefined): number {
  if (message?.startsWith("{")) {
    try {
      const seconds = (JSON.parse(message) as { timeout_seconds?: unknown })
        ?.timeout_seconds;
      if (
        typeof seconds === "number" &&
        Number.isInteger(seconds) &&
        seconds >= 0
      ) {
        return seconds;
      }
    } catch {
      // Not JSON: the orchestrator refuses it with its own sentence.
    }
  }
  return DEPLOY_WAIT_TIMEOUT_SECONDS;
}

/**
 * The activity that runs carbon-deploy's WAIT (archive_deploy_wait, AEGIS
 * ADR-149): the orchestrator answers once the deploy run concluded, or at the
 * wait's timeout, so its limit is that timeout plus a margin rather than the
 * ten minutes of the other repository actions. The call is one gRPC round
 * trip, with no heartbeat; the wait touches nothing, so a retry only waits
 * again.
 */
function deployWaitActivity(timeoutSeconds: number) {
  return proxyActivities<typeof activities>({
    startToCloseTimeout: `${timeoutSeconds + DEPLOY_WAIT_MARGIN_SECONDS} seconds`,
    retry: {
      maximumAttempts: 3,
    },
  }).runRepositoryActionActivity;
}

/**
 * The activity that runs a ParallelAgents panel once: its limit is the longest
 * of its agents' run limits plus the same margin, it heartbeats while the
 * panel runs, and it has one attempt. A panel has no re-attach guard, so a
 * retry would start a second panel while the first one's agents run on.
 */
function parallelAgentsActivity(limitSeconds: number) {
  return proxyActivities<typeof activities>({
    startToCloseTimeout: `${limitSeconds + AGENT_RUN_LIMIT_MARGIN_SECONDS} seconds`,
    heartbeatTimeout: AGENT_RUN_HEARTBEAT_TIMEOUT,
    retry: {
      maximumAttempts: 1,
    },
  }).executeParallelAgentsActivity;
}

/**
 * The activities that run a ContainerRun or ParallelContainerRun state: their
 * limit is the state's bound plus a margin, so the state's timeout, which
 * the container's own timeout never outlasts, ends the step, not the ten
 * minutes of the other activities. A state that may wait beyond its bound for
 * its steps' cache and artifacts gives its end here instead, so its activity
 * waits as long. With `taskQueue`, they run on the build host whose unpushed
 * image the state uses (AEGIS ADR-174 D6).
 */
function containerRunActivities(boundSeconds: number, taskQueue?: string) {
  return proxyActivities<typeof activities>({
    startToCloseTimeout: `${boundSeconds + CONTAINER_RUN_MARGIN_SECONDS} seconds`,
    heartbeatTimeout: CONTAINER_RUN_HEARTBEAT_TIMEOUT,
    retry: {
      maximumAttempts: 3,
    },
    // A node whose worker is gone would otherwise hold the state until its
    // own timeout.
    ...(taskQueue
      ? { taskQueue, scheduleToStartTimeout: NODE_TAKES_WITHIN }
      : {}),
  });
}

/** How long a node's worker has to take a step sent to that node. */
const NODE_TAKES_WITHIN = "10 minutes";

/**
 * The activity that removes a state's services: short, retried, and run even
 * when the state is cancelled, so a cancelled run leaves no database running.
 */
const STOP_STATE_SERVICES_OPTIONS: ActivityProxyOptions<typeof activities> = {
  startToCloseTimeout: "2 minutes",
  retry: { maximumAttempts: 5 },
};
const { stopStateServicesActivity } = proxyActivities<typeof activities>(
  STOP_STATE_SERVICES_OPTIONS,
);

/** Removes a state's services on the queue they started on. */
function stopStateServicesActivityOn(taskQueue: string | undefined) {
  return taskQueue
    ? proxyActivities<typeof activities>({
        ...STOP_STATE_SERVICES_OPTIONS,
        taskQueue,
      }).stopStateServicesActivity
    : stopStateServicesActivity;
}

/**
 * Run `step` with the state's services (AEGIS ADR-169, Update of 2026-12-19,
 * where a service is declared): they start before the state's steps, which
 * start once every declared port accepts a connection, and they are removed
 * when the state ends, whatever its outcome. A service that does not start
 * fails the state with "service <name> of state <STATE> did not start:
 * <reason>". With `taskQueue`, the services start and stop on that queue's
 * node, where the state's steps run.
 */
async function withStateServices<T>(
  state: WorkflowState,
  stateName: string,
  blackboard: Blackboard,
  executionId: string,
  bound: StateBound,
  room: SendingRoom,
  texts: RunTexts,
  step: () => Promise<T>,
  taskQueue?: string,
): Promise<T> {
  if (!state.services || state.services.length === 0) return await step();
  const ids = {
    execution_id: executionId,
    state_name: stateName,
    tenant_id: (blackboard.tenant_id as string | undefined) || undefined,
  };
  const { renderTemplate } = templatesOf(texts);
  const services = state.services.map((service) => ({
    name: service.name,
    image: renderTemplate(service.image, blackboard),
    env: Object.fromEntries(
      Object.entries(service.env ?? {}).map(([k, v]) => [
        k,
        renderTemplate(String(v), blackboard),
      ]),
    ),
    command: service.command ?? [],
    ports: service.ports,
    registry_credentials: service.registry_credentials ?? "",
    ...(service.network ? { network: service.network } : {}),
  }));
  try {
    try {
      const { startStateServicesActivity } = containerRunActivities(
        bound.seconds,
        taskQueue,
      );
      await ask(room, startStateServicesActivity, { ...ids, services });
    } catch (error) {
      throw new Error(innermostMessage(error), { cause: error });
    }
    return await step();
  } finally {
    await CancellationScope.nonCancellable(() =>
      stopStateServicesActivityOn(taskQueue)(ids),
    );
  }
}

/**
 * The queue of the node a container state with services runs on (AEGIS
 * ADR-169). A service runs in the engine of the node that started it, and
 * only that node's steps reach it, while every member's worker polls the
 * run's queue: so the member that answers takes the state's services, its
 * steps and their removal. None for a state without services, and none on a
 * worker whose node is not named, which leaves the state on the run's queue.
 */
function stateNodeQueue(
  state: WorkflowState,
  stateName: string,
  visit: number,
): Promise<string | undefined> | undefined {
  if (!state.services || state.services.length === 0) return undefined;
  if (state.kind !== "ContainerRun" && state.kind !== "ParallelContainerRun") {
    return undefined;
  }
  if (!visitTakes("service-node", stateName, visit)) return undefined;
  return chosenNodeQueue();
}

async function chosenNodeQueue(): Promise<string | undefined> {
  const answer = await proxyActivities<typeof activities>({
    startToCloseTimeout: "1 minute",
    retry: { maximumAttempts: 5 },
  }).chooseStateNodeActivity();
  return answer?.task_queue;
}

/** A later workflow task, which the end of a short timer begins. */
const nextTask: NextTask = {
  mayWait: (request) => workflow.patched(`request-waits:${request}`),
  begun: () => sleep(1),
};

/** Asks for a step once the run has room to send its request. */
function ask<P, R>(
  room: SendingRoom,
  step: (request: P) => Promise<R>,
  request: NoInfer<P>,
): Promise<R> {
  const wait = room.ask(request, nextTask);
  return wait ? wait.then(() => step(request)) : step(request);
}

/** The message of an error's innermost cause: an activity's own reason. */
function innermostMessage(error: unknown): string {
  let message = error instanceof Error ? error.message : String(error);
  let current: unknown = error;
  for (let depth = 0; depth < 10 && current instanceof Error; depth++) {
    if (current.message) message = current.message;
    current = current.cause;
  }
  return message;
}

/** The time a container step's activity is given beyond its state's bound. */
const CONTAINER_RUN_MARGIN_SECONDS = 60;

/**
 * Without a heartbeat for this long, a container step's worker is lost. Its
 * activity beats every ten seconds while the step runs. Without this limit a
 * run whose worker was replaced holds its room on the server until the step's
 * own limit, a cancelled run too.
 */
const CONTAINER_RUN_HEARTBEAT_TIMEOUT = "1 minute";

/**
 * Whether this visit of a state asks for the activity `change` put before its
 * others. Temporal replays a run on the worker that takes it over, and a visit
 * made on an older worker has no such activity in its history: asking for it
 * would leave the run standing still. So a visit already made is repeated as
 * it was, and a new one takes the change. The mark names the visit: one shared
 * by the whole run would be found at its first visits too, once a later visit
 * had left it.
 */
function visitTakes(change: string, stateName: string, visit: number): boolean {
  return workflow.patched(`${change}:${stateName}:${visit}`);
}

/**
 * The activity that runs an ImageBuild state (AEGIS ADR-174): its limit is
 * the state's bound, which the build is also sent and stops at, plus the time
 * it may wait for another build on its host, which its bound does not count,
 * and a margin. It heartbeats, so a lost worker does not hold the run for all
 * of that. It retries only a transport error, since every outcome of a build
 * is answered, not thrown; a build sent again builds from the host's cache.
 * It runs on `taskQueue`, the run's build host's own (AEGIS ADR-174 D6), or
 * on the run's queue for a build sent before a run had one.
 */
function imageBuildActivity(boundSeconds: number, taskQueue?: string) {
  return proxyActivities<typeof activities>({
    startToCloseTimeout: `${boundSeconds + IMAGE_BUILD_TURN_WAIT_SECONDS + IMAGE_BUILD_MARGIN_SECONDS} seconds`,
    heartbeatTimeout: IMAGE_BUILD_HEARTBEAT_TIMEOUT,
    retry: {
      maximumAttempts: 3,
    },
    ...(taskQueue ? { taskQueue } : {}),
  }).runImageBuildActivity;
}

/**
 * The queue of the run's build host. The run's first build asks for one on
 * the queue only the build hosts of its tenant poll, and waits there until one
 * takes it or the state's bound is near; a member that is no build host is
 * never sent a build it would refuse. Builds that ask together all take the
 * host that answered first.
 */
async function runBuildHostQueue(
  buildHost: RunBuildHost,
  tenantId: string,
  boundSeconds: number,
): Promise<string> {
  if (buildHost.task_queue) return buildHost.task_queue;
  const wait = buildHostWaitSeconds(boundSeconds);
  const answer = await proxyActivities<typeof activities>({
    taskQueue: imageBuildTaskQueue(workflowInfo().taskQueue, tenantId),
    scheduleToStartTimeout: `${wait} seconds`,
    startToCloseTimeout: "1 minute",
    retry: { maximumAttempts: 3 },
  })
    .chooseBuildHostActivity()
    .catch((error: unknown) => {
      if (wasNeverTaken(error)) return undefined;
      throw error;
    });
  if (!answer) {
    throw new Error(
      `no build host of tenant ${tenantId} took the build within ${wait} s`,
    );
  }
  buildHost.task_queue ??= answer.task_queue;
  return buildHost.task_queue;
}

/** The time an image build's activity is given beyond its state's bound. */
const IMAGE_BUILD_MARGIN_SECONDS = 60;

/**
 * The longest an image build waits for another one on its host. The
 * orchestrator ends the wait then (TURN_WAIT in its run_image_build.rs): an
 * activity that ended sooner would send the build again while it waits.
 */
const IMAGE_BUILD_TURN_WAIT_SECONDS = 6 * 3600;

/** Without a heartbeat for this long, an image build's worker is lost. */
const IMAGE_BUILD_HEARTBEAT_TIMEOUT = "2 minutes";

/**
 * The bound a state's omitted `timeout` gives it at least: the default a
 * Human state has always had, now every kind's (ADR-015, Update of
 * 2026-12-19). Wide until p95 data on step durations exists.
 */
export const STATE_TIMEOUT_DEFAULT_SECONDS = 3600;

/**
 * A run's bound when its workflow sets no `timeout`: six hours, GitHub
 * Actions' own default (AEGIS ADR-015, Update of 2026-12-23, item 2). Wide
 * until p95 data on run durations exists.
 */
const RUN_TIMEOUT_DEFAULT_SECONDS = 21600;

/**
 * A state's bound. A declared `timeout` is the bound, exactly. An omitted one
 * is the larger of STATE_TIMEOUT_DEFAULT_SECONDS and the step's own limit,
 * which the step reports once it knows it (an agent's run limit is read by an
 * activity), so a step is never cut before its own limit.
 */
class StateBound {
  /** When the state began, in ms. */
  readonly startedAt = Date.now();
  readonly declared: boolean;
  seconds: number;
  /** What the step may wait beyond the bound, in seconds. */
  private waits = 0;

  constructor(timeout: string | undefined) {
    this.declared = timeout !== undefined && timeout !== "";
    this.seconds = this.declared
      ? parseTimeout(timeout as string)
      : STATE_TIMEOUT_DEFAULT_SECONDS;
  }

  /** The step's own limit, in seconds: an omitted timeout widens to it. */
  ownLimit(seconds: number): void {
    if (!this.declared && seconds > this.seconds) this.seconds = seconds;
  }

  /** The step may wait `seconds` that its bound does not count. */
  mayWait(seconds: number): void {
    this.waits = seconds;
  }

  /** When the state ends, in seconds after it began. */
  get end(): number {
    return this.seconds + this.waits;
  }

  /** When the bound is reached, in ms, for a step that may wait beyond it. */
  get ownTimeEndsAt(): number | undefined {
    return this.waits > 0 ? this.startedAt + this.seconds * 1000 : undefined;
  }
}

/**
 * Lets a container state wait beyond its bound for its steps' cache and
 * artifacts (zaru ITEM-823). No try of a step starts after the bound: their
 * activity is told when that is. A visit made on an older worker keeps the end
 * its history has, and a state whose steps have neither leaves no mark.
 */
function mayWaitForStepFiles(
  bound: StateBound,
  steps: Parameters<typeof stepFilesSeconds>[0],
  stateName: string,
  visit: number,
): void {
  const seconds = stepFilesSeconds(steps);
  if (seconds > 0 && visitTakes("step-files-wait", stateName, visit)) {
    bound.mayWait(seconds);
  }
}

/**
 * A duration as the orchestrator writes and reads a container's
 * `resources.timeout` (humantime: "30m", "1h 30m", "90s"), in whole seconds;
 * undefined when it is not one.
 */
function durationSeconds(text: string | undefined): number | undefined {
  if (typeof text !== "string" || text.trim() === "") return undefined;
  const units: Record<string, number> = {
    ms: 0.001,
    msec: 0.001,
    s: 1,
    sec: 1,
    secs: 1,
    second: 1,
    seconds: 1,
    m: 60,
    min: 60,
    mins: 60,
    minute: 60,
    minutes: 60,
    h: 3600,
    hr: 3600,
    hrs: 3600,
    hour: 3600,
    hours: 3600,
    d: 86400,
    day: 86400,
    days: 86400,
    w: 604800,
    week: 604800,
    weeks: 604800,
  };
  const parts = text.trim().split(/\s+/);
  let total = 0;
  for (const part of parts) {
    const m = part.match(/^(\d+)([a-z]+)$/);
    if (!m || units[m[2]] === undefined) return undefined;
    total += parseInt(m[1], 10) * units[m[2]];
  }
  return Math.floor(total);
}

/**
 * A container step's resources as sent to the orchestrator: its own timeout,
 * or the state's bound if that is shorter or the step sets none, so the
 * container stops when its state does.
 */
function containerResourcesWithin(
  resources: ContainerResources | undefined,
  boundSeconds: number,
): ContainerResources {
  const own = durationSeconds(resources?.timeout);
  const seconds =
    own === undefined ? boundSeconds : Math.min(own, boundSeconds);
  return { ...(resources ?? {}), timeout: `${seconds}s` };
}

/**
 * Runs a state's step within its bound (ADR-015, Update of 2026-12-19). A
 * step still running at its bound is cancelled, its activities and child
 * workflow with it, and fails with "State <NAME> timed out after <N> s": the
 * run takes the state's on_failure transition if it declares one, and
 * otherwise fails. A Human state is bounded by its own wait, whose timeout
 * answers its default_response. An ImageBuild state lasts longer than its bound
 * by the time it may wait for another build, and its build, which stops at the
 * bound itself, does not. A container state lasts longer by the time its steps'
 * cache and artifacts may take; a step whose own time ran out fails as one that
 * is cut at the bound.
 */
async function runWithinStateTimeout(
  state: WorkflowState,
  stateName: string,
  step: (bound: StateBound) => Promise<any>,
): Promise<any> {
  const bound = new StateBound(state.timeout);
  if (state.kind === "Human") return await step(bound);

  const timedOut = (seconds: number) => {
    const failure = `State ${stateName} timed out after ${seconds} s`;
    if (state.transitions?.some((t) => t.condition === "on_failure")) {
      return { status: "failed" as const, error: failure, timed_out: true };
    }
    throw new Error(failure);
  };
  const scope = new CancellationScope();
  let settled = false;
  const outcome = scope.run(() => step(bound));
  outcome.then(
    () => {
      settled = true;
    },
    () => {
      settled = true;
    },
  );
  for (;;) {
    if (settled) break;
    const end = bound.end;
    const remainingMs = bound.startedAt + end * 1000 - Date.now();
    if (remainingMs <= 0) break;
    // Wakes when the step ends, when the state's end moves (an omitted timeout
    // widens to the step's own limit, a build may wait), or at that end.
    await condition(() => settled || bound.end !== end, remainingMs);
  }
  if (settled) {
    try {
      return await outcome;
    } catch (error) {
      if (!ranOutOfTime(error)) throw error;
      return timedOut(bound.seconds);
    }
  }

  scope.cancel();
  return timedOut(bound.end);
}

const {
  validateOutputActivity,
  storeTrajectoryPatternActivity,
  fetchWorkflowDefinition,
  executeOutputHandlerActivity,
  runRepositoryActionActivity,
  runImageGenerateActivity,
} = agentActivities;

/**
 * A publish gives up on its own after 30 s (PUBLISH_EVENT_TIMEOUT_MS), so an
 * attempt still running after a minute is lost or stuck, and Temporal retries
 * it then rather than after the ten minutes the other activities are given.
 * Execution eea94d78's first publish never finished (2026-12-19), and five
 * runs of 2026-12-18 each waited out ten minutes for a retry that succeeded.
 *
 * The attempts are bounded by time and not by number. A run fails when one of
 * its events is given up, and three attempts are over after about a minute of
 * a slow orchestrator, or after seconds of one that refuses connections while
 * it is replaced. The same time bounds the wait for a worker to take the
 * activity, which has no other limit. A refusal that no retry changes still
 * ends it at once. Temporal does not compare these options on replay.
 */
const { publishEventActivity } = proxyActivities<typeof activities>({
  startToCloseTimeout: "1 minute",
  scheduleToCloseTimeout: "15 minutes",
  retry: { initialInterval: "1 second", maximumInterval: "30 seconds" },
});

const workspaceActivities = proxyActivities<{
  createEphemeralWorkspaceActivity: typeof import("../activities/index.js").createEphemeralWorkspaceActivity;
  destroyWorkspaceVolumeActivity: typeof import("../activities/index.js").destroyWorkspaceVolumeActivity;
}>({
  startToCloseTimeout: "2 minutes",
  retry: {
    maximumAttempts: 3,
  },
});

/**
 * How long a run's shared volume (AEGIS ADR-050) is kept should its run's
 * end fail to destroy it: a day from when it was made, the most a node
 * allows by default (`spec.storage.seaweedfs.max_ttl_hours`). It does not
 * bound the run: the orchestrator's clean-up leaves the volume of a run that
 * is on record and has not ended, however long the run takes
 * (aegis-architecture ITEM-652).
 */
const SHARED_VOLUME_TTL_HOURS = 24;

/**
 * A shared volume's size limit in MiB (AEGIS ADR-050): its declared
 * `size_limit_bytes` rounded up, else the orchestrator's default of 512.
 */
function sharedVolumeSizeMb(sizeLimitBytes: number | undefined): number {
  if (sizeLimitBytes === undefined) return 512;
  return Math.ceil(sizeLimitBytes / (1024 * 1024));
}

/**
 * The keys the `update_blackboard` action never writes: each is set by the
 * interpreter when the blackboard is built (`repository` when the run holds
 * one, `human` when a Human state answers) and read by it or by the
 * templates. They are the orchestrator's `RESERVED_STATE_NAMES`, which
 * registration refuses as state names (AEGIS ITEM-46). A state's name is
 * reserved as well, because the state's result is stored under it.
 */
const RESERVED_BLACKBOARD_KEYS: ReadonlySet<string> = new Set([
  // AEGIS ITEM-176: the run's workspace is the run's to place, never a
  // state's to write.
  "workspace_volume_id",
  "workspace_volume_id_remote_path",
  "input",
  "intent",
  "tenant_id",
  "attachments",
  "workflow",
  "blackboard",
  "human",
  "repository",
]);

/**
 * The repository actions: each maps an `Action` state's action name to the
 * RepositoryAction the orchestrator runs on what the run holds: the
 * repository for the `repository_*` actions, and for carbon-forge's
 * `tree_*` actions (AEGIS ADR-147) the Carbon Forge tree, written to a lane
 * of the run's own and landed as one changeset, `drift_report` that lane's
 * drift report before the landing, advice the orchestrator answers and the
 * state passes on unjudged (AEGIS ADR-147 Update
 * drift-report-at-the-gate-2026-10-23); carbon-forge's `tree_cut`
 * names the landed state as a cut, and carbon-deploy's `archive_render` and
 * `archive_push` render that cut to the git archive and push it, and
 * `archive_deploy_wait` waits for the deploy run the push starts on the
 * remote (AEGIS ADR-149). Their image sibling is
 * `image_generate` (IMAGE_ACTION), which the orchestrator runs through
 * RunImageGenerate into the run's volume.
 */
const REPOSITORY_ACTIONS: Readonly<Record<string, RepositoryAction>> = {
  repository_diff: "diff",
  repository_commit: "commit",
  repository_land: "land",
  tree_diff: "tree_diff",
  tree_write: "tree_write",
  drift_report: "drift_report",
  tree_land: "tree_land",
  tree_cut: "tree_cut",
  archive_render: "archive_render",
  archive_push: "archive_push",
  archive_deploy_wait: "archive_deploy_wait",
  // Carbon Forge ADR-0228 D5: an alert raised or resolved in the run's
  // workspace with its execution token, never gated.
  alert_raise: "alert_raise",
  alert_resolve: "alert_resolve",
  // AEGIS ADR-147 Update `run-without-a-tree-2026-12-31` W6: a heartbeat of
  // an alert source in the run's workspace.
  alert_heartbeat: "alert_heartbeat",
};

/**
 * The image action: an `Action` state that generates images with the node's
 * image generation model, run by the orchestrator's RunImageGenerate, as the
 * repository actions are run by RunRepositoryAction.
 */
const IMAGE_ACTION = "image_generate";

/**
 * The host actions (AEGIS ADR-157 D4, D10, D11): host state and edge fleet
 * steps, an edge daemon release through hubs, a rollout's health check, and
 * tool_call (a remote server's tool, such as cloudflare.execute),
 * agent_create (an agent manifest registered as the run's person), and
 * workflow_create (a workflow manifest judged, then registered as the run's
 * person), run by the orchestrator's RunHostAction under the run's own
 * authority.
 * host_state_apply, edge_fleet_invoke, edge_daemon_release and a gated
 * tool_call wait at the approval gate as the run's person, or run at once
 * on that person's standing "always allow".
 */
const HOST_ACTIONS: ReadonlySet<string> = new Set([
  "host_state_plan",
  "host_state_apply",
  "edge_fleet_invoke",
  "edge_daemon_release",
  "http_check",
  "tool_call",
  "provider_state_plan",
  "provider_state_apply",
  "agent_create",
  "workflow_create",
]);

/**
 * The host actions whose approval the orchestrator answers at once (ADR-126
 * D2), so the run waits for the person by its own activity and the action's
 * limit is the action's alone. tool_call, the provider state actions and
 * agent_create still wait at the gate inside their call, so theirs covers
 * the wait.
 */
const HOST_ACTIONS_GATED_APART: ReadonlySet<string> = new Set([
  "host_state_plan",
  "host_state_apply",
  "edge_fleet_invoke",
  "edge_daemon_release",
  "http_check",
]);

/** Without a heartbeat for this long, a host action's worker is lost. */
const HOST_ACTION_HEARTBEAT_TIMEOUT = "1 minute";

/** A host action's own limit in seconds, its activity's: two hours, or twelve for one that waits at the gate inside its call. */
function hostActionLimitSeconds(action: string): number {
  return (HOST_ACTIONS_GATED_APART.has(action) ? 2 : 12) * 3600;
}

/** The limit of the wait for a gated host action's person in seconds, its activity's: the gate's 72 hours and one more. */
const HOST_ACTION_APPROVAL_LIMIT_SECONDS = 73 * 3600;

/**
 * The activity that runs a host action. An apply over several hosts, one at
 * a time, may take a while, so its limit is two hours; an action that still
 * waits at the gate inside its call keeps twelve. It heartbeats, so a worker
 * replaced mid-step (its host rolled, ADR-157 D6) fails the step within a
 * minute, with the reason. It has one attempt: a retry would apply twice or
 * ask for a second approval.
 */
function hostActionActivity(action: string) {
  return proxyActivities<typeof activities>({
    startToCloseTimeout: HOST_ACTIONS_GATED_APART.has(action)
      ? "2 hours"
      : "12 hours",
    heartbeatTimeout: HOST_ACTION_HEARTBEAT_TIMEOUT,
    retry: { maximumAttempts: 1 },
  }).runHostActionActivity;
}

/**
 * The activity that waits for a gated host action's person (ADR-126 D4):
 * beyond the gate's 72 hours, after which the request expires and the wait
 * answers its refusal. It only reads the outcome, so a worker lost mid-wait
 * is replaced by a retry that waits again.
 */
function hostActionApprovalActivity() {
  return proxyActivities<typeof activities>({
    startToCloseTimeout: "73 hours",
    heartbeatTimeout: HOST_ACTION_HEARTBEAT_TIMEOUT,
    retry: { maximumAttempts: 10 },
  }).awaitHostActionApprovalActivity;
}

/**
 * How often a step refused for placement (ADR-157 D6: it would act on the
 * host of the node that took it) is placed again, each attempt taken by
 * whichever worker polls next, before the state fails with the reason.
 */
const HOST_ACTION_PLACEMENT_ATTEMPTS = 6;

/** The wait before a step refused for placement is placed again, per attempt. */
const HOST_ACTION_PLACEMENT_BACKOFF_MS = 5_000;

/**
 * The refusal of a `System` state, the orchestrator's own sentence: no
 * workflow runs a shell command in the orchestrator (security-audits/019).
 */
export const SYSTEM_STATE_REFUSAL =
  "kind: System is not supported: a workflow runs a command in a container. Write kind: ContainerRun with an image and a command, or kind: Action for the workflow's own operations.";

/**
 * The workflow's own operations, in the order a refusal names them: an
 * `Action` state names one of these, and the state machine runs it itself,
 * with no model in the loop and never through a shell.
 */
const ACTIONS = [
  "update_blackboard",
  "repository_diff",
  "repository_commit",
  "repository_land",
  "tree_diff",
  "tree_write",
  "drift_report",
  "tree_land",
  "tree_cut",
  "archive_render",
  "archive_push",
  "archive_deploy_wait",
  "alert_raise",
  "alert_resolve",
  "alert_heartbeat",
  IMAGE_ACTION,
  "host_state_plan",
  "host_state_apply",
  "edge_fleet_invoke",
  "edge_daemon_release",
  "http_check",
  "tool_call",
  "provider_state_plan",
  "provider_state_apply",
  "agent_create",
  "workflow_create",
] as const;

/**
 * Whether a blackboard key names a volume or a storage path a state mounts
 * (AEGIS ITEM-176): every `<name>_volume_id` a ContainerRun volume entry
 * resolves through, with its `_remote_path`. The orchestrator refuses the same
 * keys in a caller's blackboard overrides.
 */
function drivesAMount(key: string): boolean {
  return key.endsWith("_volume_id") || key.endsWith("_remote_path");
}

/**
 * Writes an `update_blackboard` state's rendered values onto the blackboard's
 * top level, so a later state reads each as `{{blackboard.<key>}}`. A reserved
 * key or a state's name fails the state before any key is written.
 */
function writeBlackboard(
  values: Record<string, string>,
  blackboard: Blackboard,
  stateNames: readonly string[],
  texts: RunTexts,
): { status: "success"; exit_code: 0; updated: string[] } {
  const keys = Object.keys(values);
  for (const key of keys) {
    if (
      RESERVED_BLACKBOARD_KEYS.has(key) ||
      drivesAMount(key) ||
      stateNames.includes(key)
    ) {
      throw new Error(
        `update_blackboard cannot write the reserved key '${key}'.`,
      );
    }
  }
  texts.keep(values);
  for (const key of keys) {
    blackboard[key] = values[key];
  }
  return { status: "success", exit_code: 0, updated: keys };
}

/**
 * Runs a repository action on the repository the run holds, through the
 * orchestrator's RunRepositoryAction. The answer's fields are the state's
 * output; an answer's sentence fails the state with that sentence, so its
 * on_failure transition takes it. archive_deploy_wait runs under its own
 * limit, the wait's timeout plus a margin.
 */
async function runRepositoryStep(
  action: RepositoryAction,
  message: string | undefined,
  executionId: string,
  blackboard: Blackboard,
  stateName: string,
  room: SendingRoom,
): Promise<any> {
  const runAction =
    action === "archive_deploy_wait"
      ? deployWaitActivity(deployWaitTimeoutSeconds(message))
      : runRepositoryActionActivity;
  const answer = await ask(room, runAction, {
    workflow_execution_id: executionId,
    action,
    // The request's one argument field: commit's commit message, tree_write's
    // change message, tree_land's intent for the lane's landing (each the
    // state's args.message), tree_cut's and archive_render's cut name, and
    // archive_deploy_wait's bare cut name or JSON object of its arguments
    // (each the state's args.cut, else its args.message); archive_push,
    // drift_report and the diffs take none.
    message:
      action === "commit" ||
      action === "tree_write" ||
      action === "tree_land" ||
      action === "tree_cut" ||
      action === "archive_render" ||
      action === "archive_deploy_wait" ||
      action === "alert_raise" ||
      action === "alert_resolve" ||
      action === "alert_heartbeat"
        ? message
        : undefined,
    // The state this step is: the orchestrator's gate checks it against the
    // run's manifest (AEGIS ADR-164, Update of 2026-12-16, item 3).
    state_name: stateName,
    tenant_id: (blackboard.tenant_id as string | undefined) || undefined,
  });
  const output = {
    commit_sha: answer.commit_sha,
    branch: answer.branch,
    ref: answer.ref,
    diff: answer.diff,
  };
  if (answer.sentence) {
    return {
      status: "failed",
      exit_code: 1,
      error: answer.sentence,
      output: { ...output, sentence: answer.sentence },
    };
  }
  return { status: "success", exit_code: 0, output };
}

/**
 * Runs the image action on the run's volume, through the orchestrator's
 * RunImageGenerate, the image sibling of runRepositoryStep. The rendered
 * `prompt` is required; `alias`, `size`, `count` and `path` are sent when the
 * state sets them and they render non-empty. The answer's files are the
 * state's output; an answer's sentence fails the state with that sentence, so
 * its on_failure transition takes it.
 */
async function runImageGenerateStep(
  args: Record<string, string>,
  executionId: string,
  blackboard: Blackboard,
  room: SendingRoom,
): Promise<any> {
  const prompt = args.prompt;
  if (prompt === undefined || prompt.trim() === "") {
    throw new Error("'prompt' is required: what the image shows");
  }
  const params: {
    workflow_execution_id: string;
    prompt: string;
    alias?: string;
    size?: string;
    count?: string;
    path?: string;
    tenant_id?: string;
  } = { workflow_execution_id: executionId, prompt };
  for (const key of ["alias", "size", "count", "path"] as const) {
    if (args[key] !== undefined && args[key] !== "") params[key] = args[key];
  }
  const tenantId = (blackboard.tenant_id as string | undefined) || undefined;
  if (tenantId) params.tenant_id = tenantId;

  const answer = await ask(room, runImageGenerateActivity, params);
  const output = { files: answer.files };
  if (answer.sentence) {
    return {
      status: "failed",
      exit_code: 1,
      error: answer.sentence,
      output: { ...output, sentence: answer.sentence },
    };
  }
  return { status: "success", exit_code: 0, output };
}

/**
 * Runs an ImageBuild state (AEGIS ADR-174) through the orchestrator's
 * RunImageBuild. Every field of the build but its network is rendered
 * against the blackboard, as a ContainerRun's are; the build is sent with
 * the state's bound, at which the engine stops it. A built image's reference
 * and the facts of the build are the state's output, so a later state reads
 * `<STATE>.output.image`. Any other outcome, and a transport error once the
 * activity's attempts are spent, fails the state with the sentence, so its
 * on_failure transition takes it: the build has no retry of its own. It runs
 * on `taskQueue`, the host of an unpushed image it uses, or else on the run's
 * build host.
 */
async function runImageBuildStep(
  state: WorkflowState,
  stateName: string,
  executionId: string,
  blackboard: Blackboard,
  bound: StateBound,
  buildHost: RunBuildHost,
  room: SendingRoom,
  texts: RunTexts,
  visit: number,
  taskQueue?: string,
): Promise<any> {
  const build = state.image_build;
  if (!build || !build.source) {
    throw new Error(
      `Invalid ImageBuild state '${stateName}': missing its build`,
    );
  }
  // A run that was under way before this keeps the end its history has.
  if (visitTakes("image-build-wait", stateName, visit)) {
    bound.mayWait(IMAGE_BUILD_TURN_WAIT_SECONDS + IMAGE_BUILD_MARGIN_SECONDS);
  }
  const { renderTemplate } = templatesOf(texts);
  const render = (text: string) => renderTemplate(text, blackboard);
  const buildArgs: Record<string, string> = {};
  for (const [k, v] of Object.entries(build.build_args ?? {})) {
    buildArgs[k] = render(String(v));
  }
  const target = build.target ? render(build.target) : "";
  const tenantId = (blackboard.tenant_id as string | undefined) || undefined;
  const params = {
    workflow_execution_id: executionId,
    state_name: stateName,
    name: render(build.name),
    source: {
      tree: render(build.source.tree),
      revision: render(build.source.revision),
    },
    context: render(build.context),
    file: render(build.file),
    ...(target ? { target } : {}),
    platforms: (build.platforms ?? []).map(render),
    build_args: buildArgs,
    destination: render(build.destination),
    ...(build.network ? { network: build.network } : {}),
    timeout: `${bound.seconds}s`,
    ...(tenantId ? { tenant_id: tenantId } : {}),
  };

  let answer: ImageBuildAnswer;
  try {
    const queue =
      taskQueue ??
      (visitTakes("build-host", stateName, visit)
        ? await runBuildHostQueue(buildHost, tenantId ?? "", bound.seconds)
        : undefined);
    answer = await ask(room, imageBuildActivity(bound.seconds, queue), {
      ...params,
      most_answered: room.answer(),
    });
  } catch (error) {
    const sentence = `image build: ${failureWithCauses(error)}`;
    return {
      status: "failed",
      exit_code: 1,
      error: sentence,
      output: { sentence },
    };
  }
  if (answer.outcome === "built" && answer.image) {
    const output: Record<string, unknown> = { image: answer.image };
    for (const key of ["image_id", "registry", "digest"] as const) {
      if (answer[key]) output[key] = answer[key];
    }
    output.node_id = answer.node_id;
    output.duration_ms = answer.duration_ms;
    // AEGIS ADR-174 D6: an unpushed image is kept on its build host, so the
    // run's later states that use it are sent to that host's queue.
    if (answer.task_queue && answer.image.startsWith("sha256:")) {
      output.task_queue = answer.task_queue;
      // The routing reads only this record, never the blackboard
      // (aegis-architecture ITEM-285).
      recordBuiltImage(buildHost, answer.image, answer.task_queue);
    }
    return { status: "success", exit_code: 0, output };
  }
  const sentence =
    answer.sentence ??
    (answer.outcome === "built"
      ? "image build: the orchestrator answered built with no image"
      : `image build: ${answer.outcome}`);
  return {
    status: "failed",
    exit_code: 1,
    error: sentence,
    output: {
      outcome: answer.outcome,
      sentence,
      log: answer.log,
      node_id: answer.node_id,
      duration_ms: answer.duration_ms,
    },
  };
}

/** A host action's answer, its result read as JSON where it is JSON. */
function hostActionResult(resultJson: string): unknown {
  try {
    return JSON.parse(resultJson);
  } catch {
    return resultJson;
  }
}

/** A field of a host action's JSON result, if the result is an object. */
function resultField(result: unknown, key: string): unknown {
  return result && typeof result === "object"
    ? (result as Record<string, unknown>)[key]
    : undefined;
}

/**
 * The sentence of a host action whose activity failed rather than answered.
 * A heartbeat timeout means its worker was lost mid-step, most often because
 * the step rolled the worker's own host or node.
 */
function hostActionFailure(action: string, error: unknown): string {
  const causes = failureWithCauses(error);
  if (/heartbeat/i.test(causes)) {
    return `${action}: the worker running it stopped heartbeating, so its node or host was replaced mid-step; the step failed at once instead of waiting out its limit, and what it changed on the hosts is unknown until a plan reports it (${causes})`;
  }
  return `${action}: ${causes}`;
}

/**
 * Runs a host action (AEGIS ADR-157 D4) through the orchestrator's
 * RunHostAction. A step the orchestrator refuses for placement (D6) is
 * placed again; a gated step's approval is waited for by its own activity
 * (ADR-126). The action's result is the state's output; a refusal, a result
 * that did not do what it was asked (a failed host, an unhealthy check), or
 * a lost worker fails the state with its sentence, so its on_failure
 * transition takes it.
 */
async function runHostActionStep(
  action: string,
  args: Record<string, string>,
  executionId: string,
  blackboard: Blackboard,
  stateName: string,
  room: SendingRoom,
): Promise<any> {
  const tenantId = (blackboard.tenant_id as string | undefined) || undefined;
  const scope = {
    workflow_execution_id: executionId,
    ...(tenantId ? { tenant_id: tenantId } : {}),
  };
  // The state this step is: the orchestrator's gate checks it against the
  // run's manifest (AEGIS ADR-164, Update of 2026-12-16, item 3).
  const step = { ...scope, action, args, state_name: stateName };
  const failed = (error: string, result?: unknown) => ({
    status: "failed",
    exit_code: 1,
    error,
    output: { result, sentence: error },
  });
  let answer: RunHostActionResponse;
  try {
    answer = await ask(room, hostActionActivity(action), step);
    for (
      let attempt = 1;
      resultField(hostActionResult(answer.result_json), "placement_refused");
      attempt++
    ) {
      if (attempt >= HOST_ACTION_PLACEMENT_ATTEMPTS) {
        return failed(
          `${action}: each of ${HOST_ACTION_PLACEMENT_ATTEMPTS} attempts was taken by a node on a host this step acts on, and no worker off its targets took it: ${answer.sentence ?? ""}`,
          hostActionResult(answer.result_json),
        );
      }
      await sleep(HOST_ACTION_PLACEMENT_BACKOFF_MS * attempt);
      answer = await ask(room, hostActionActivity(action), step);
    }
    const pending = resultField(
      hostActionResult(answer.result_json),
      "approval_pending",
    );
    const approvalId = resultField(pending, "approval_id");
    if (typeof approvalId === "string" && approvalId !== "") {
      answer = await hostActionApprovalActivity()({
        ...scope,
        approval_id: approvalId,
      });
    }
  } catch (error) {
    return failed(hostActionFailure(action, error));
  }
  const result = hostActionResult(answer.result_json);
  if (answer.sentence || !answer.ok) {
    return failed(answer.sentence ?? `${action} did not succeed`, result);
  }
  return { status: "success", exit_code: 0, output: { result } };
}

/**
 * The action by which a run enters the deploy environment its state names; the
 * orchestrator reads which one from the run's own manifest.
 */
const ENVIRONMENT_ENTER = "environment_enter";

/**
 * Enters the deploy environment a state names (Carbon Forge ADR-0217 D3.9)
 * before the state starts. The orchestrator answers each call at once with
 * where the run stands: in, waiting for a reviewer, waiting for a time, or
 * refused. Each wait is the workflow's own, and the run asks again after it.
 * Answers nothing once the run is in, else the failed state's output, so its
 * on_failure transition takes it. The orchestrator refuses the state's steps
 * itself until the run is in. It is told when the run's own limit ends the
 * run, and refuses a wait that would outlast it (AEGIS ADR-015, Update of
 * 2026-12-23).
 */
async function enterEnvironment(
  stateName: string,
  executionId: string,
  blackboard: Blackboard,
  runEndsAt: string,
): Promise<any> {
  const tenantId = (blackboard.tenant_id as string | undefined) || undefined;
  const scope = {
    workflow_execution_id: executionId,
    ...(tenantId ? { tenant_id: tenantId } : {}),
  };
  const failed = (error: string) => ({
    status: "failed",
    exit_code: 1,
    error,
    output: { sentence: error },
  });
  // Asking again changes nothing, so a lost call is retried.
  const { runHostActionActivity } = proxyActivities<typeof activities>({
    startToCloseTimeout: "2 minutes",
    heartbeatTimeout: HOST_ACTION_HEARTBEAT_TIMEOUT,
    retry: { maximumAttempts: 10 },
  });
  try {
    for (;;) {
      const answer = await runHostActionActivity({
        ...scope,
        action: ENVIRONMENT_ENTER,
        args: { run_ends_at: runEndsAt },
        state_name: stateName,
      });
      if (answer.ok) return undefined;
      const result = hostActionResult(answer.result_json);
      const approvalId = resultField(
        resultField(result, "approval_pending"),
        "approval_id",
      );
      const waitSeconds = resultField(result, "wait_seconds");
      if (typeof approvalId === "string" && approvalId !== "") {
        await hostActionApprovalActivity()({
          ...scope,
          approval_id: approvalId,
        });
      } else if (typeof waitSeconds === "number") {
        await sleep(Math.max(1, waitSeconds) * 1_000);
      } else {
        return failed(
          answer.sentence ??
            `state ${stateName} was not let into its environment`,
        );
      }
    }
  } catch (error) {
    return failed(hostActionFailure(ENVIRONMENT_ENTER, error));
  }
}

/** Whether a state runs containers whose size decides where it runs. */
function takesStepRoom(
  state: WorkflowState,
  stateName: string,
  visit: number,
): boolean {
  return (
    (state.kind === "ContainerRun" || state.kind === "ParallelContainerRun") &&
    visitTakes("step-room", stateName, visit)
  );
}

/** A state as its room on a server is taken and given back by. */
function stepRoomOf(
  stateName: string,
  executionId: string,
  blackboard: Blackboard,
) {
  const tenantId = (blackboard.tenant_id as string | undefined) || undefined;
  return {
    workflow_execution_id: executionId,
    state_name: stateName,
    ...(tenantId ? { tenant_id: tenantId } : {}),
  };
}

/**
 * Takes room for a container state on a server (AEGIS ADR-152, Update
 * `steps-by-size-2026-12-23`), before the state's bound begins to run. The
 * orchestrator answers each ask at once: the server the state runs on, how long
 * to wait before asking again, or the refusal the state fails with. It ends the
 * wait itself, after an hour. `imageQueue` is the queue of the one host whose
 * unpushed image the state uses. With no server named, the state stays on the
 * queue it would have had.
 */
async function takeStepRoom(
  room: ReturnType<typeof stepRoomOf>,
  imageQueue: string | undefined,
): Promise<{ task_queue?: string; refused?: any }> {
  const queue = workflowInfo().taskQueue;
  const onlyNode = nodeOfTaskQueue(queue, imageQueue);
  const { takeStepRoomActivity } = proxyActivities<typeof activities>({
    startToCloseTimeout: "1 minute",
    retry: { maximumAttempts: 10 },
  });
  for (;;) {
    const answer = await takeStepRoomActivity({
      ...room,
      ...(onlyNode ? { only_node: onlyNode } : {}),
    });
    if (answer?.refused) {
      return {
        refused: {
          status: "failed",
          error: answer.refused,
          output: { sentence: answer.refused },
        },
      };
    }
    if (!answer?.wait_seconds) {
      return { task_queue: nodeTaskQueue(queue, answer?.node_id) };
    }
    await sleep(answer.wait_seconds * 1_000);
  }
}

/**
 * Gives a state's room back, also when the state was cancelled. The
 * orchestrator counts nothing for a run that has ended, so a room that could
 * not be given back fails no state.
 */
async function giveBackStepRoom(
  room: ReturnType<typeof stepRoomOf>,
): Promise<void> {
  const { giveBackStepRoomActivity } = proxyActivities<typeof activities>({
    startToCloseTimeout: "1 minute",
    retry: { maximumAttempts: 5 },
  });
  try {
    await CancellationScope.nonCancellable(() =>
      giveBackStepRoomActivity(room),
    );
  } catch (error) {
    workflow.log.warn("A container state's room was not given back", {
      state_name: room.state_name,
      error: innermostMessage(error),
    });
  }
}

/**
 * Whether a ContainerRun volume entry names the run's repository (`repository`
 * or `repository:<label>`). The orchestrator mounts it; the worker passes the
 * name through as written.
 */
function namesRunRepository(volumeName: string): boolean {
  return volumeName === "repository" || volumeName.startsWith("repository:");
}

/**
 * A container step's volume entries as the orchestrator is sent them: an
 * entry named for a volume of the run on the blackboard (`<name>_volume_id`:
 * its workspace, or a `spec.storage.shared_volumes` entry, AEGIS ADR-050)
 * names it by its id, and any other keeps the name it was written with.
 */
function runVolumes(
  volumes: ContainerVolumeMount[] | undefined,
  blackboard: Blackboard,
): ContainerVolumeMount[] {
  return (volumes ?? []).map((volume) => {
    if (namesRunRepository(volume.name)) return { ...volume };
    const id = blackboard[`${volume.name}_volume_id`] as string | undefined;
    return { ...volume, name: id ?? volume.name };
  });
}

/**
 * The run's repository as the blackboard carries it: the first prepared
 * entry's label, its path inside a step's container, its work branch, the
 * binding's ref, the commit the work branch started from and the tracked
 * test files the preparation listed. A field the entry does not carry is
 * null. Nothing else of the entry is copied: no binding, no author, no
 * credential, no URL.
 */
function repositoryOnBlackboard(
  entry: RunRepositoryEntry,
): BlackboardRepository {
  const text = (value: unknown): string | null =>
    typeof value === "string" && value !== "" ? value : null;
  const label = text(entry.label);
  return {
    label,
    path: label === null ? null : `/workspace/${label}`,
    branch: text(entry.branch),
    ref: text(entry.ref),
    started_from: text(entry.started_from),
    tests:
      Array.isArray(entry.tests) &&
      entry.tests.every((path) => typeof path === "string")
        ? [...entry.tests]
        : null,
  };
}

interface GenericWorkflowInput {
  workflow_id: string;
  input: Record<string, any>;
  /** ADR-092: Natural-language steering extracted from the caller's request. */
  intent?: string;
  blackboard?: Record<string, any>;
  /** Tenant slug derived from the caller's JWT. Threaded through all
   *  downstream gRPC calls for tenant-scoped isolation. */
  tenant_id?: string;
  /** Security context name for policy enforcement. Threaded through all
   *  downstream gRPC calls for security-context-scoped policy. */
  security_context_name?: string;
  /** When this workflow is invoked as a child, the parent's execution ID. */
  parent_execution_id?: string;
  /** The most the run's answer may weigh, when a parent run takes it into its
   *  own history. */
  most_answered?: number;
  /** ADR-113: structured references to files attached at dispatch time.
   * Surfaced into the blackboard as `attachments` so workflow templates can
   * reach them via `{{attachments}}`, threaded into agent gRPC calls as
   * ExecuteAgentRequest.attachments, and merged into INTENT_INPUTS env for
   * ContainerRun states (ADR-087 three-layer hydration). */
  attachments?: import("../types.js").AttachmentRef[];
  /** The run's repositories as the orchestrator prepared them; the first is
   *  written onto the blackboard as `repository`. */
  repositories?: RunRepositoryEntry[];
}

/**
 * AEGIS Generic Interpreter Workflow
 *
 * This workflow acts as an interpreter for AEGIS workflow definitions.
 * Instead of compiling definitions to creating TS code, it fetches the definition
 * at runtime and executes it step-by-step.
 */
/** How the run's end is told once Temporal has cancelled the run. */
interface CancelledRun {
  /** Set as soon as the run can publish its events. */
  tell?: () => Promise<void>;
}

/**
 * The generic interpreter. Every concurrency group the run or one of its
 * states asked for is released when the run ends, whatever the outcome
 * (AEGIS ADR-050, Update of 2026-12-19, E4 item 4).
 */
export async function aegis_workflow(
  args: GenericWorkflowInput,
): Promise<WorkflowResult> {
  // Registered before the humanInput signal, as every handler is, before any await.
  const groups = new RunGroups(workflowInfo().workflowId);
  const cancelled: CancelledRun = {};
  try {
    const result = await runAegisWorkflow(args, groups, cancelled);
    return fitted(result, args.most_answered);
  } catch (error) {
    // A cancelled run's own scope publishes nothing more, so its end is told
    // outside it: the orchestrator then ends the run's record, its steps, its
    // services and its networks (zaru ITEM-1984). An older worker asked for no
    // such event, so its history is replayed without one.
    if (isCancellation(error) && workflow.patched("cancelled-run-told")) {
      await CancellationScope.nonCancellable(async () => {
        try {
          await cancelled.tell?.();
        } catch (untold) {
          workflow.log.warn("The end of a cancelled run could not be told", {
            error: String(untold),
          });
        }
      });
    }
    throw error;
  } finally {
    await CancellationScope.nonCancellable(() => groups.release());
  }
}

async function runAegisWorkflow(
  args: GenericWorkflowInput,
  groups: RunGroups,
  cancelled: CancelledRun,
): Promise<WorkflowResult> {
  const {
    workflow_id,
    input,
    intent: argsIntent,
    blackboard: blackboardOverridesArg,
    tenant_id,
    security_context_name,
    attachments: argsAttachments,
    repositories,
  } = args;
  // ADR-113: dispatch-time attachments. Empty array when the dispatch carries
  // none — keeps Handlebars context shape stable so `{{#each attachments}}`
  // doesn't blow up on undefined.
  const attachments = argsAttachments ?? [];
  let blackboardOverrides = blackboardOverridesArg;
  const info = workflowInfo();
  const executionId = info.workflowId; // In AEGIS, Temporal workflowId is the Execution UUID
  let temporalSequenceNumber = 1;

  let workflowId: string | undefined = workflow_id;

  // Register the humanInput signal at workflow root — MUST be before any await/activity
  // to satisfy Temporal's determinism requirements. A single signal registration covers
  // all Human states in the workflow. clearResponse() is called after each Human state
  // consumes the value so successive Human gates wait for distinct signals.
  // The signal's first argument is the response; its optional second is the
  // person's feedback, read by a transition's `feedback:` as `{{human.feedback}}`;
  // its optional third is the sub of the person who answered, which the
  // gate's WorkflowStateExited carries as `answered_by`. The orchestrator sends
  // null for either when it has none: a non-string is absent.
  const humanInputSignal =
    defineSignal<[string, string?, string?]>("humanInput");
  let humanResponse: string | null = null;
  let humanFeedback: string | undefined;
  let humanAnsweredBy: string | undefined;
  setHandler(
    humanInputSignal,
    (response: string, feedback?: string, answeredBy?: string) => {
      humanResponse = response;
      humanFeedback = typeof feedback === "string" ? feedback : undefined;
      humanAnsweredBy = typeof answeredBy === "string" ? answeredBy : undefined;
    },
  );

  const humanSignal: HumanSignal = {
    getResponse: () => humanResponse,
    getFeedback: () => humanFeedback,
    getAnsweredBy: () => humanAnsweredBy,
    clearResponse: () => {
      humanResponse = null;
      humanFeedback = undefined;
      humanAnsweredBy = undefined;
    },
  };

  // The orchestrator applies a run's events in order and refuses one that is
  // ahead of the one before. So steps that run side by side send theirs one
  // after the other: an event waits until the one before it was answered.
  let lastEvent: Promise<void> | undefined;
  const room = new SendingRoom(workflowInfo);
  const texts = new RunTexts();
  // Asked once, before the run's first event: a run an older worker began is
  // replayed as that worker sent its events and goes on so to its end, or it
  // would stand still on the worker that takes it over.
  const outlivesCancellation = workflow.patched("events-outlive-cancellation");
  // Asked once here too: a run an older worker began ends as it would have
  // ended there, with its output unchecked.
  const checksOutput = workflow.patched("checked-final-output");
  // And here: a run begun before a run without a template had a final output
  // ends without one, whether its worker checked outputs or not.
  const givesLastOutput = workflow.patched("last-output-as-final");
  const emit = async (eventType: string, extra: any = {}) => {
    // The orchestrator takes a run's events in the order of their numbers and
    // refuses one that is ahead. So a cancelled scope, whose event would never
    // be sent, takes no number, and an event that has one is sent even when
    // its scope is cancelled meanwhile. Otherwise the run's end is refused and
    // its record stays running, with its room on the server (ITEM-565).
    const scope = CancellationScope.current();
    if (outlivesCancellation && scope.consideredCancelled) {
      await scope.cancelRequested;
    }
    const sequence = temporalSequenceNumber++;
    // A step's output goes once with an event, and only as much of it as
    // Temporal takes. What an activity is given is not compared on replay.
    const event = once({
      event_type: eventType,
      execution_id: executionId,
      // The run's tenant, which the orchestrator always starts it with: it
      // checks the run is that tenant's before it takes the event.
      tenant_id: tenant_id ?? "",
      temporal_sequence_number: sequence,
      workflow_id: workflowId,
      timestamp: new Date().toISOString(),
      ...extra,
    }) as PublishEventParams;
    const publish = () => publishEventActivity(room.fit(event));
    const send = () =>
      outlivesCancellation
        ? CancellationScope.nonCancellable(publish)
        : publish();
    // Nothing is awaited, and no mark is left, unless an event is under way:
    // a run whose steps follow one another keeps the history it always had,
    // and a run that sent these side by side on an older worker repeats that.
    const before = lastEvent;
    const sent: Promise<void> =
      before !== undefined && workflow.patched(`events-in-order:${sequence}`)
        ? before.then(send, send)
        : send();
    lastEvent = sent;
    try {
      await sent;
    } finally {
      if (lastEvent === sent) lastEvent = undefined;
    }
  };

  cancelled.tell = () =>
    emit("WorkflowExecutionCancelled", { reason: "cancelled" });

  await emit("WorkflowExecutionStarted");

  // 1. Fetch Definition, within the run's tenant (AEGIS ITEM-93): a child
  // run is started with its parent's tenant, so a Subworkflow reaches only
  // that tenant's workflows and global ones.
  const definition = await fetchWorkflowDefinition(
    workflow_id,
    tenant_id ?? "",
  );
  workflowId = definition.workflow_id;

  // ADR-087: Resolve tenant_id early — needed for workspace provisioning
  const resolvedTenantId = tenant_id || definition.tenant_id || "";

  // ADR-087: provision ephemeral workspace volume if spec.storage.workspace is declared
  let workspaceVolumeId: string | undefined;
  if (definition.spec_storage?.workspace?.storage_class === "ephemeral") {
    const ws = definition.spec_storage.workspace;
    const bbKey = ws.blackboard_key ?? "workspace_volume_id";
    const result = await workspaceActivities.createEphemeralWorkspaceActivity({
      execution_id: executionId,
      ttl_hours: ws.ttl_hours ?? 1,
      tenant_id: resolvedTenantId,
      size_limit_mb: ws.size_limit_mb ?? 256,
    });
    workspaceVolumeId = result.volume_id;
    const workspaceRemotePath: string | undefined = result.remote_path;
    blackboardOverrides = {
      ...(blackboardOverrides ?? {}),
      [bbKey]: workspaceVolumeId,
      [`${bbKey}_remote_path`]: workspaceRemotePath,
    };
  } else if (
    definition.spec_storage?.workspace?.storage_class === "persistent" &&
    definition.spec_storage.workspace.volume_id
  ) {
    const ws = definition.spec_storage.workspace;
    const bbKey = ws.blackboard_key ?? "workspace_volume_id";
    blackboardOverrides = {
      ...(blackboardOverrides ?? {}),
      [bbKey]: ws.volume_id,
    };
  }

  // AEGIS ADR-050: each ephemeral volume the workflow declares under
  // spec.storage.shared_volumes is created for the run, owned by it, and
  // named on the blackboard as `<name>_volume_id`, which every step's volume
  // entry of that name mounts. It is set over the caller's blackboard, so a
  // caller never names one. It is destroyed with the workspace.
  const sharedVolumeIds: string[] = [];
  for (const volume of definition.spec_storage?.shared_volumes ?? []) {
    if (volume.storage_class !== "ephemeral") continue;
    const result = await workspaceActivities.createEphemeralWorkspaceActivity({
      execution_id: executionId,
      ttl_hours: SHARED_VOLUME_TTL_HOURS,
      tenant_id: resolvedTenantId,
      size_limit_mb: sharedVolumeSizeMb(volume.size_limit_bytes),
    });
    sharedVolumeIds.push(result.volume_id);
    blackboardOverrides = {
      ...(blackboardOverrides ?? {}),
      [`${volume.name}_volume_id`]: result.volume_id,
    };
  }

  // ADR-087 D4 (aegis-architecture ITEM-104): the run's ephemeral workspace
  // and its shared volumes (ADR-050) are destroyed on every terminal state, a
  // cancellation included, once. The requests run outside the run's scope, so
  // a cancelled run still makes them; a failure to destroy is logged and left
  // to the volume's TTL.
  const destroyWorkspace = async (): Promise<void> => {
    const volumes = [
      ...(workspaceVolumeId === undefined ? [] : [workspaceVolumeId]),
      ...sharedVolumeIds.splice(0),
    ];
    workspaceVolumeId = undefined;
    if (volumes.length === 0) return;
    await CancellationScope.nonCancellable(async () => {
      for (const volume_id of volumes) {
        try {
          await workspaceActivities.destroyWorkspaceVolumeActivity({
            volume_id,
            execution_id: executionId,
            tenant_id: resolvedTenantId,
          });
        } catch (err) {
          workflow.log.warn(
            "Failed to destroy workspace volume; TTL will clean up",
            { error: String(err), volume_id },
          );
        }
      }
    });
  };

  // 2. Initialize Blackboard (ADR-092: intent + input namespace)
  // ADR-113: surface dispatch-time attachments at three layers:
  //   1. Top-level `{{attachments}}` for Handlebars iteration.
  //   2. `input.attachments` so the existing ADR-092 INTENT_INPUTS fallback
  //      (which serializes `blackboard.input`) carries them into the
  //      ContainerRun env without per-state plumbing.
  //   3. Threaded onto Agent state's executeAgentActivity gRPC call below.
  const inputWithAttachments: Record<string, any> =
    attachments.length > 0 ? { ...input, attachments } : input;
  const blackboard: Blackboard = {
    ...definition.context,
    ...(blackboardOverrides ?? {}),
    tenant_id: resolvedTenantId,
    intent: argsIntent ?? "",
    input: inputWithAttachments,
    attachments,
    workflow: {
      name: definition.name,
      version: definition.version,
      context: definition.context ?? {},
      storage: definition.spec_storage ?? {},
    },
  };
  // The run's repository, for `{{repository.path}}` and the rest.
  if (Array.isArray(repositories) && repositories.length > 0) {
    blackboard.repository = repositoryOnBlackboard(repositories[0]);
  }

  // The run's concurrency group (E4): it starts once it holds the group, and
  // a run superseded while it waits ends cancelled without starting.
  const holdGroup = async (
    spec: { group: string; cancel_in_progress?: boolean },
    stateName?: string,
  ): Promise<boolean> => {
    const group = templatesOf(texts).renderTemplate(spec.group, blackboard);
    if (group.trim() === "") {
      throw new Error(
        `the concurrency group "${spec.group}" renders empty against the run's input`,
      );
    }
    return groups.acquire(
      resolvedTenantId,
      group,
      spec.cancel_in_progress === true,
      async (holder) => {
        await emit("WorkflowConcurrencyWaiting", {
          group,
          holder_execution_id: holder,
          ...(stateName !== undefined ? { state_name: stateName } : {}),
        });
      },
      stateName,
    );
  };
  const endCancelled = async (): Promise<WorkflowResult> => {
    const reason = groups.supersededReason ?? "cancelled";
    await emit("WorkflowExecutionCancelled", {
      reason,
      final_blackboard: blackboard,
    });
    return { status: "cancelled", error: reason, blackboard };
  };
  if (definition.concurrency) {
    let held: boolean;
    try {
      held = await holdGroup(definition.concurrency);
    } catch (err) {
      const error = err instanceof Error ? err.message : String(err);
      await destroyWorkspace();
      await emit("WorkflowExecutionFailed", {
        error,
        final_blackboard: blackboard,
      });
      return { status: "failed", error, blackboard };
    }
    if (!held) {
      await destroyWorkspace();
      return endCancelled();
    }
  }

  // 3. Execution Loop
  const DEFAULT_MAX_STATE_VISITS = 5;
  const DEFAULT_MAX_TOTAL_TRANSITIONS = 50;

  // Every state entered on any branch counts against the run's transition
  // limit, and every visit of a state on any branch against its visit limit
  // (AEGIS ADR-015, Update of 2026-12-19, `needs`, item 4).
  let iterationCount = 0;
  const maxIterations = Math.min(
    definition.max_total_transitions ?? DEFAULT_MAX_TOTAL_TRANSITIONS,
    100,
  );
  const stateVisitCounts: Record<string, number> = {};
  // The one host every image build of the run goes to (AEGIS ADR-174 D6).
  const buildHost: RunBuildHost = {};

  // `needs` (AEGIS ADR-015, Update of 2026-12-19): the initial state's path
  // is one branch, and each state that names `needs` starts a branch of its
  // own once every state it needs has ended a visit other than `failed`.
  const needsStates = Object.entries(definition.states).filter(
    ([, s]) => Array.isArray(s.needs) && s.needs.length > 0,
  );
  const succeededStates = new Set<string>();
  const startedNeedsStates = new Set<string>();
  // The states whose failure no transition took, in the order they failed.
  const unroutedFailures: string[] = [];

  /** How one branch ended. */
  type BranchEnd =
    | { kind: "ended"; state: string | null; output: any }
    | { kind: "failed"; state: string | null; result: WorkflowResult };
  /** The branch that ended last; its end is the run's when nothing failed. */
  let lastEnd: BranchEnd | null = null;
  /** The first branch that failed; its failure is the run's. */
  let firstFailure: Extract<BranchEnd, { kind: "failed" }> | null = null;
  const branches: Promise<void>[] = [];

  // A run has one humanInput signal, so Human gates on concurrent branches
  // open one at a time (item 7).
  let gateTail: Promise<void> = Promise.resolve();
  const oneGateAtATime = async <T>(open: () => Promise<T>): Promise<T> => {
    const previous = gateTail;
    let release!: () => void;
    gateTail = new Promise<void>((resolve) => {
      release = resolve;
    });
    await previous;
    try {
      return await open();
    } finally {
      release();
    }
  };

  const startReadyStates = () => {
    for (const [name, s] of needsStates) {
      if (startedNeedsStates.has(name)) continue;
      if (!(s.needs ?? []).every((needed) => succeededStates.has(needed))) {
        continue;
      }
      startedNeedsStates.add(name);
      branches.push(runBranch(name));
    }
  };

  const runBranch = async (start: string): Promise<void> => {
    const end = await followBranch(start);
    lastEnd = end;
    if (end.kind === "failed" && firstFailure === null) firstFailure = end;
  };

  const followBranch = async (start: string): Promise<BranchEnd> => {
    let currentState: string | null = start;
    // The state the branch ran before the current one, for a failed end's reason.
    let previousState: string | null = null;

    for (;;) {
      if (iterationCount >= maxIterations) {
        const err = "Max iterations exceeded";
        return {
          kind: "failed",
          state: currentState,
          result: {
            status: "failed",
            error: err,
            iterations: iterationCount,
            final_state: currentState ?? undefined,
            blackboard,
          },
        };
      }
      iterationCount++;
      const stateName: string = currentState;
      const state = definition.states[stateName];

      if (!state) {
        const err = `State "${stateName}" not found in definition`;
        return {
          kind: "failed",
          state: stateName,
          result: {
            status: "failed",
            error: err,
            iterations: iterationCount,
            final_state: stateName,
            blackboard,
          },
        };
      }

      // Track state visits
      stateVisitCounts[stateName] = (stateVisitCounts[stateName] || 0) + 1;
      const effectiveMaxVisits = Math.min(
        state.max_state_visits ?? DEFAULT_MAX_STATE_VISITS,
        20,
      );

      // Check per-state visit limit
      if (stateVisitCounts[stateName] > effectiveMaxVisits) {
        await emit("WorkflowStateVisitLimitExceeded", {
          state_name: stateName,
          max_visits: effectiveMaxVisits,
          actual_visits: stateVisitCounts[stateName] - 1,
        });
        // The visit-limit event is informational; WorkflowExecutionFailed is
        // the terminal event the orchestrator ends the execution's record on.
        const visitLimitError = `State "${stateName}" exceeded max_state_visits limit of ${effectiveMaxVisits}`;
        return {
          kind: "failed",
          state: stateName,
          result: {
            status: "failed" as const,
            output: {
              error: visitLimitError,
            },
            iterations: iterationCount,
            final_state: stateName,
            blackboard,
          },
        };
      }

      const visit = stateVisitCounts[stateName];
      try {
        const enterAndRun = async () => {
          // A state's deploy environment is entered before anything of the
          // state's is held or started, and outside its timeout.
          const refused =
            state.environment && visitTakes("environment", stateName, visit)
              ? await enterEnvironment(
                stateName,
                executionId,
                blackboard,
                runEndsAt,
              )
              : undefined;
          if (refused) {
            await emit("WorkflowStateEntered", { state_name: stateName });
            return refused;
          }
          // A state's own concurrency group is held only while it runs (E4 item 1).
          if (
            state.concurrency &&
            !(await holdGroup(state.concurrency, stateName))
          ) {
            throw new Error(groups.supersededReason ?? "superseded");
          }
          const takesRoom = takesStepRoom(state, stateName, visit);
          let givenNode: string | undefined;
          try {
            await emit("WorkflowStateEntered", { state_name: stateName });
            // AEGIS ADR-174 D6: a state that uses an unpushed image runs, with
            // its services, on the host that built it, so room is asked for
            // there.
            const { renderTemplate } = templatesOf(texts);
            const buildQueue = buildHostQueue(
              stateName,
              stateImageTexts(state, (text) =>
                renderTemplate(text, blackboard),
              ),
              builtImageQueues(buildHost),
            );
            const given: { task_queue?: string; refused?: any } = takesRoom
              ? await takeStepRoom(
                  stepRoomOf(stateName, executionId, blackboard),
                  buildQueue,
                )
              : {};
            if (given.refused) return given.refused;
            givenNode = nodeOfTaskQueue(
              workflowInfo().taskQueue,
              given.task_queue,
            );
            // Any other state with services is kept on one node, asked for
            // within its bound, unless it was given a node with its room.
            const stateQueue = given.task_queue ?? buildQueue;
            return await runWithinStateTimeout(state, stateName, (bound) => {
              const start = (taskQueue?: string) =>
                withStateServices(
                  state,
                  stateName,
                  blackboard,
                  executionId,
                  bound,
                  room,
                  texts,
                  () =>
                    executeState(
                      state,
                      stateName,
                      blackboard,
                      emit,
                      room,
                      texts,
                      executionId,
                      humanSignal,
                      Object.keys(definition.states),
                      bound,
                      security_context_name,
                      taskQueue,
                      buildHost,
                      visit,
                    ),
                  taskQueue,
                );
              // Nothing is awaited unless a node is asked for: a wait here
              // would put the state's timer before its first activity, and
              // a run begun on an older worker holds them the other way.
              const chosen = stateQueue
                ? undefined
                : stateNodeQueue(state, stateName, visit);
              return chosen ? chosen.then(start) : start(stateQueue);
            });
          } catch (error) {
            // Said below, and not with this error as its cause: a run's error
            // is what its innermost cause says.
            if (!givenNode || !wasNeverTaken(error)) throw error;
          } finally {
            if (takesRoom) {
              await giveBackStepRoom(
                stepRoomOf(stateName, executionId, blackboard),
              );
            }
            if (state.concurrency) await groups.release(stateName);
          }
          throw new Error(
            `state ${stateName} was given room on server ${givenNode}, whose worker took none of its steps for ${NODE_TAKES_WITHIN}`,
          );
        };
        // Execute State
        const stateOutput =
          state.kind === "Human"
            ? await oneGateAtATime(enterAndRun)
            : await enterAndRun();

        await emit("WorkflowStateExited", {
          state_name: stateName,
          output: stateOutput,
        });

        // Update Blackboard — state handlers already return structured objects
        // with `status` at root and `output` nested, so store directly.
        blackboard[stateName] = stateOutput;

        // A Human state's answer is the blackboard's `human`, so a transition's
        // `feedback:` and every later state read `{{human.response}}` and
        // `{{human.feedback}}`.
        if (state.kind === "Human") {
          blackboard.human = {
            response: stateOutput.response,
            feedback:
              typeof stateOutput.feedback === "string"
                ? stateOutput.feedback
                : "",
          };
        }

        // A visit that did not fail satisfies the states that need this one.
        if (stateOutput?.status !== "failed") {
          succeededStates.add(stateName);
          startReadyStates();
        }

        // Check Terminal
        if (!state.transitions || state.transitions.length === 0) {
          // A terminal state that says `outcome: failed` ends the run failed.
          if (state.outcome === "failed") {
            throw new Error(
              failedOutcomeReason(
                stateName,
                previousState,
                previousState === null ? undefined : blackboard[previousState],
              ),
            );
          }
          // A failed step ends the run failed unless a transition takes its
          // failure, and a terminal state has none to take it (AEGIS ADR-015,
          // Update of 2026-12-19, item 4).
          if (stateOutput?.status === "failed") {
            unroutedFailures.push(stateName);
            throw new Error(unroutedFailureReason(stateName, stateOutput));
          }
          return { kind: "ended", state: stateName, output: stateOutput };
        }

        // Transition
        const taken = await evaluateTransitions(
          stateName,
          state.transitions,
          stateOutput,
          blackboard,
          texts,
        );
        // A failed step none of whose transitions matched ends the run failed,
        // as a terminal one does above.
        if (!taken && stateOutput?.status === "failed") {
          unroutedFailures.push(stateName);
          throw new Error(unroutedFailureReason(stateName, stateOutput));
        }
        previousState = stateName;
        currentState = taken ? taken.target : null;

        // A taken transition's `feedback:` is rendered and put on the blackboard
        // as `human.feedback`, which the entered state's input reads as it reads
        // a prior state's output.
        if (taken && typeof taken.feedback === "string") {
          const human =
            blackboard.human && typeof blackboard.human === "object"
              ? blackboard.human
              : {};
          blackboard.human = {
            ...human,
            feedback: templatesOf(texts, MOST_FEEDBACK).renderTemplate(
              taken.feedback,
              blackboard,
            ),
          };
        }

        if (currentState === null) {
          return { kind: "ended", state: null, output: stateOutput };
        }
      } catch (error) {
        // An activity's failure reaches here as "Activity task failed" with
        // the activity's own error as its cause. The run's error is that
        // cause: the orchestrator's sentence for a step it refused.
        const errMsg = innermostMessage(error);
        return {
          kind: "failed",
          state: stateName,
          result: {
            status: "failed",
            error: errMsg,
            iterations: iterationCount,
            final_state: stateName,
            blackboard,
          },
        };
      }
    }
  };

  // Every branch runs to its end, and a branch may start others as it goes.
  // They run in one scope, which a supersession in a concurrency group cancels.
  const runScope = new CancellationScope();
  groups.cancelsOnSupersession(runScope);

  // The run's own bound (AEGIS ADR-015, Update of 2026-12-23): a timer from
  // the run's first state, so the wait for its concurrency group above does
  // not count. It is a timer of the run and not Temporal's execution timeout,
  // which would end the run with no event, reason or cleanup. At the bound
  // every branch is cancelled, and the run fails whatever a branch makes of
  // the cancellation; a failure a branch had already ended on stays first.
  const runLimitSeconds = definition.timeout
    ? parseTimeout(definition.timeout)
    : RUN_TIMEOUT_DEFAULT_SECONDS;
  const runEndsAt = new Date(
    Date.now() + runLimitSeconds * 1000,
  ).toISOString();
  const runLimit = { running: true, reached: false };
  // A run begun before this bound existed has no such timer in its history,
  // and Temporal refuses a replay that asks for one. It keeps no limit.
  const runLimitTimer = workflow.patched("run-limit")
    ? sleep(runLimitSeconds * 1000)
    : new Promise<void>(() => {});
  void runLimitTimer.then(
    () => {
      if (!runLimit.running) return;
      runLimit.reached = true;
      const earlier = firstFailure?.result;
      const earlierReason = earlier?.error ?? earlier?.output?.error;
      const reason = `Run timed out after ${runLimitSeconds} s`;
      firstFailure = {
        kind: "failed",
        state: firstFailure?.state ?? null,
        result: {
          status: "failed",
          error: earlierReason ? `${earlierReason}; ${reason}` : reason,
          final_state: earlier?.final_state,
          blackboard,
        },
      };
      runScope.cancel();
    },
    // The run itself was cancelled, and its timer with it.
    () => {},
  );
  try {
    await runScope.run(async () => {
      branches.push(runBranch(definition.initial_state));
      for (let awaited = 0; awaited < branches.length;) {
        const upTo = branches.length;
        await Promise.all(branches.slice(awaited, upTo));
        awaited = upTo;
      }
    });
  } catch (err) {
    if (groups.supersededBy === undefined && !runLimit.reached) throw err;
  } finally {
    runLimit.running = false;
    // The run has ended, however it ended: a cancellation that the scope
    // rethrows passes through here too (ADR-087 D4, ITEM-104).
    await destroyWorkspace();
  }

  // A run superseded in its concurrency group ends cancelled, with the reason.
  if (groups.supersededBy !== undefined) return endCancelled();

  // The needs states that never started: held back by a failure no
  // transition took, or skipped (item 5).
  const notStarted = needsStates
    .map(([name]) => name)
    .filter((name) => !startedNeedsStates.has(name));
  const heldBack = notStarted.filter((name) =>
    dependsOnAny(definition, name, unroutedFailures),
  );
  const skipped = notStarted.filter((name) => !heldBack.includes(name));

  const failure = firstFailure as Extract<BranchEnd, { kind: "failed" }> | null;
  if (failure !== null) {
    const result = failure.result;
    const reason = result.error ?? result.output?.error;
    const named =
      heldBack.length > 0
        ? `${reason} (held back: ${heldBack.join(", ")})`
        : reason;
    await emit("WorkflowExecutionFailed", {
      error: named,
      final_blackboard: blackboard,
    });
    if (result.error !== undefined) {
      return { ...result, error: named, iterations: iterationCount };
    }
    return {
      ...result,
      output: { ...result.output, error: named },
      iterations: iterationCount,
    };
  }

  const end = lastEnd as Extract<BranchEnd, { kind: "ended" }> | null;
  let finalOutput: unknown;
  if (definition.output_template) {
    try {
      finalOutput = evaluateOutputTemplate(
        definition.output_template,
        definition.output_schema,
        blackboard,
        texts,
        checksOutput,
      );
      const found = checksOutput
        ? misfit(definition.output_schema, finalOutput)
        : undefined;
      if (found) {
        throw new Error(
          `the workflow's output does not fit its output_schema: ${found}`,
        );
      }
    } catch (err) {
      // No state is left to fail, so the run does. An error thrown from here
      // would not end it: Temporal would ask for the same turn again.
      const error = err instanceof Error ? err.message : String(err);
      await emit("WorkflowExecutionFailed", {
        error,
        final_blackboard: blackboard,
      });
      return {
        status: "failed",
        error,
        iterations: iterationCount,
        final_state: end?.state ?? undefined,
        blackboard,
      };
    }
  } else if (givesLastOutput) {
    finalOutput = effectiveOutput(end?.output);
  }
  await emit("WorkflowExecutionCompleted", {
    final_blackboard: blackboard,
    final_output: finalOutput,
    ...(skipped.length > 0 ? { skipped_states: skipped } : {}),
  });
  return {
    status: "completed",
    output: end?.output,
    iterations: iterationCount,
    final_state: end?.state ?? undefined,
    blackboard,
    final_output: finalOutput,
  };
}

/**
 * Whether `state` needs, directly or through the states it needs, any of
 * `failed` (AEGIS ADR-015, Update of 2026-12-19, `needs`, item 5).
 */
function dependsOnAny(
  definition: TemporalWorkflowDefinition,
  state: string,
  failed: readonly string[],
): boolean {
  const seen = new Set<string>();
  const pending = [...(definition.states[state]?.needs ?? [])];
  while (pending.length > 0) {
    const next = pending.pop() as string;
    if (failed.includes(next)) return true;
    if (seen.has(next)) continue;
    seen.add(next);
    pending.push(...(definition.states[next]?.needs ?? []));
  }
  return false;
}

// ----------------------------------------------------------------------------
// Helper Functions (Same logic as workflow-generator.ts but adapted for static context)
// ----------------------------------------------------------------------------

async function executeState(
  state: WorkflowState,
  stateName: string,
  blackboard: Blackboard,
  emit: (eventType: string, extra?: any) => Promise<void>,
  room: SendingRoom,
  texts: RunTexts,
  executionId: string,
  humanSignal: HumanSignal,
  stateNames: readonly string[],
  bound: StateBound,
  securityContextName?: string,
  taskQueue?: string,
  buildHost: RunBuildHost = {},
  visit = 1,
): Promise<any> {
  const {
    renderTemplate,
    renderTemplateRaw,
    renderCommandElement,
    renderCacheKey,
  } = templatesOf(texts);
  switch (state.kind) {
    case "Agent":
      if (!state.agent || !state.input)
        throw new Error("Invalid Agent State: missing agent or input");

      let iteration = 1;
      let currentInput = renderTemplate(state.input, blackboard);
      // Resolve per-state intent: render state.intent template if present,
      // otherwise fall back to the workflow-level intent from the blackboard (ADR-092).
      const resolvedIntent: string = state.intent
        ? renderTemplate(state.intent, blackboard)
        : typeof blackboard.intent === "string"
          ? blackboard.intent
          : "";
      const resolvedAgent = renderTemplate(state.agent, blackboard);
      if (!resolvedAgent || resolvedAgent.trim() === "") {
        throw new Error(
          `Template resolution failed: "${state.agent}" resolved to empty string. Check blackboard keys.`,
        );
      }
      // The activity's limit follows the agent's own run limit.
      const runLimitSeconds = await ask(room, agentRunLimitSecondsActivity, {
        agentId: resolvedAgent,
        tenantId: blackboard.tenant_id as string | undefined,
      });

      // Iteration bound: state config > workflow-level context > default of 10
      const maxIterations: number = state.max_iterations ?? 10;

      // The step's own limit: each iteration one run, within its activity's
      // limit.
      bound.ownLimit(
        (runLimitSeconds + AGENT_RUN_LIMIT_MARGIN_SECONDS) * maxIterations,
      );

      // Judge agents come from the state YAML declaration (ADR-016/017).
      // Falling back to a blackboard key is an anti-pattern and is explicitly removed.
      const judges: JudgeConfig[] = state.judges || [];

      // Trajectory accumulator for Cortex (ADR-049 Pillar 2).
      // tool_name = the agent id acting as the "tool"; arguments = its output
      // and score.
      const trajectorySteps: JudgedStep[] = [];
      let lastOutput = null;

      // ADR-049 Pillar 1 — Pre-execution semantic validation
      // Run the rendered prompt through the pre-execution validator *before* spinning
      // up the agent container.  A score that results in binary_valid === false
      // short-circuits the entire state with a graceful failure so the Workflow can
      // route to a fallback state rather than burning a full iteration budget on a
      // plan the validator already knows will fail.
      if (state.pre_execution_validator) {
        const preValResult = await ask(room, validateOutputActivity, {
          output: currentInput,
          task: `Pre-execution plan validation for workflow state: ${stateName}`,
          judges: [{ agent_id: state.pre_execution_validator, weight: 1.0 }],
          context_json: JSON.stringify({
            execution_id: executionId,
            state_name: stateName,
          }),
          securityContextName,
          tenantId: blackboard.tenant_id as string | undefined,
        });
        if (preValResult.binary_valid === false) {
          await emit("WorkflowIterationFailed", {
            iteration_number: 0,
            error: `Pre-execution validator rejected plan: ${preValResult.reasoning}`,
          });
          return {
            status: "failed" as const,
            error: `Pre-execution validator (${state.pre_execution_validator}) rejected plan: ${preValResult.reasoning}`,
            pre_validation_score: preValResult.score,
          };
        }
      }

      while (iteration <= maxIterations) {
        await emit("WorkflowIterationStarted", { iteration_number: iteration });

        try {
          const isTerminalValidationAgent =
            resolvedAgent === "workflow-creator-validator-agent" ||
            stateName === "GENERATE_AND_REGISTER_WORKFLOW";

          const workspaceVolumeId =
            typeof blackboard.workspace_volume_id === "string" &&
            blackboard.workspace_volume_id.length > 0
              ? blackboard.workspace_volume_id
              : undefined;

          const run = {
            agentId: resolvedAgent,
            input: currentInput,
            intent: resolvedIntent,
            tenantId: blackboard.tenant_id as string | undefined,
            workflowExecutionId: executionId,
            securityContextName: securityContextName,
            workspaceVolumeId,
            workspaceVolumeMountPath: workspaceVolumeId
              ? "/workspace"
              : undefined,
            temperature: state.temperature,
            // ADR-113: forward dispatch-time attachments to the runtime so
            // ExecuteAgentRequest.attachments lands on the gRPC call.
            attachments: Array.isArray(blackboard.attachments)
              ? (blackboard.attachments as import("../types.js").AttachmentRef[])
              : undefined,
          };
          const wait = room.ask(run, nextTask);
          if (wait) await wait;
          const result = await agentRunActivity(
            runLimitSeconds,
            isTerminalValidationAgent,
          )({ ...run, context: room.fit(blackboard, jsonBytes(run)) });

          lastOutput = result;

          if (result.status !== "completed") {
            // Throw here — the catch block below emits WorkflowIterationFailed
            throw new Error(`Agent execution failed: ${result.error}`);
          }

          await emit("WorkflowIterationCompleted", {
            iteration_number: iteration,
            output: result.output ?? "",
          });

          if (judges.length === 0) {
            // No judges configured — treat first successful execution as valid.
            break;
          }

          const validationResult = await ask(room, validateOutputActivity, {
            output:
              typeof result.output === "string"
                ? result.output
                : JSON.stringify(result.output),
            task: currentInput,
            judges,
            consensus_strategy: state.consensus?.strategy,
            consensus_threshold: state.consensus?.threshold,
            // Pass execution context so Rust can link judge child executions
            context_json: JSON.stringify({ execution_id: executionId }),
            securityContextName,
            tenantId: blackboard.tenant_id as string | undefined,
          });

          const iterScore: number = validationResult.score ?? 0;
          trajectorySteps.push({
            tool_name: resolvedAgent,
            arguments: { output: result.output, score: iterScore },
          });

          if (validationResult.binary_valid === true) {
            // Successful iteration — commit trajectory to Cortex.
            await ask(room, storeTrajectoryPatternActivity, {
              taskSignature: `${stateName}:${executionId}`,
              steps: keptSteps(trajectorySteps),
              successScore: iterScore,
            });
            break;
          }

          if (iteration >= maxIterations) {
            // Exhausted iterations without passing validation.
            break;
          }

          await emit("RefinementApplied", {
            iteration_number: iteration,
            code_diff: validationResult.reasoning,
            agent_id: resolvedAgent,
          });

          currentInput =
            currentInput +
            `\n\nValidation failed with score ${iterScore}.\nReasoning: ${validationResult.reasoning}\nPlease refine your response.`;
          iteration++;
        } catch (error) {
          const failure = failureWithCauses(error);
          await emit("WorkflowIterationFailed", {
            iteration_number: iteration,
            error: failure,
          });
          // A state that declares an on_failure transition routes its failed
          // execution there, as its manifest says; without one the run fails.
          if (state.transitions?.some((t) => t.condition === "on_failure")) {
            return { status: "failed" as const, error: failure };
          }
          throw error;
        }
      }

      if (state.output_handler) {
        // Use the agent execution ID when available so the output handler can
        // spawn a child execution linked to the correct parent. Falls back to
        // the workflow-level executionId for states without an agent execution.
        // Extract the agent execution ID from the last iteration result.
        // Empty string signals the orchestrator to spawn a standalone execution.
        const agentExecutionId =
          lastOutput &&
          typeof lastOutput === "object" &&
          lastOutput.execution_id
            ? (lastOutput.execution_id as string)
            : "";
        try {
          const handlerResult = await ask(room, executeOutputHandlerActivity, {
            executionId: agentExecutionId,
            workflowExecutionId: executionId,
            tenantId: (blackboard.tenant_id as string) ?? "",
            finalOutput:
              typeof lastOutput === "string"
                ? lastOutput
                : JSON.stringify(lastOutput),
            handlerConfigJson: JSON.stringify(state.output_handler),
            intent: (blackboard.intent as string) ?? "",
          });
          if (
            handlerResult != null &&
            lastOutput &&
            typeof lastOutput === "object"
          ) {
            lastOutput = { ...lastOutput, output: handlerResult };
          }
        } catch (err) {
          if (state.output_handler.required) {
            throw err;
          }
          // fire-and-forget: log and continue
          console.warn("Optional output handler failed:", err);
        }
      }

      return lastOutput;

    case "System":
      // A System state ran its command with `sh -c` inside the orchestrator;
      // no workflow runs one. A definition registered before the kind was
      // refused fails here and sends nothing (security-audits/019).
      throw new Error(SYSTEM_STATE_REFUSAL);

    case "Action": {
      if (!state.action)
        throw new Error("Invalid Action State: missing action");
      // The set is closed: a name outside it fails the state before anything
      // is rendered or run.
      if (!(ACTIONS as readonly string[]).includes(state.action)) {
        throw new Error(
          `unknown action '${state.action}'; the actions are ${ACTIONS.join(", ")}`,
        );
      }
      // `args` is rendered against the blackboard and the prior states'
      // outputs, as an Agent state's input is rendered.
      const args: Record<string, string> = {};
      for (const [k, v] of Object.entries(state.args ?? {})) {
        args[k] = renderTemplate(String(v), blackboard);
      }
      if (state.action === "update_blackboard") {
        return writeBlackboard(args, blackboard, stateNames, texts);
      }
      if (state.action === IMAGE_ACTION) {
        return await runImageGenerateStep(args, executionId, blackboard, room);
      }
      if (HOST_ACTIONS.has(state.action)) {
        // The step's own limit: the action's, and the wait for its person
        // when its approval is waited for apart.
        bound.ownLimit(
          hostActionLimitSeconds(state.action) +
            (HOST_ACTIONS_GATED_APART.has(state.action)
              ? HOST_ACTION_APPROVAL_LIMIT_SECONDS
              : 0),
        );
        return await runHostActionStep(
          state.action,
          args,
          executionId,
          blackboard,
          stateName,
          room,
        );
      }
      // The message the request carries: a cut's name rides it for tree_cut
      // and archive_render, and archive_deploy_wait's cut name or JSON object,
      // read from args.cut and else args.message; an alert's arguments ride
      // as one JSON object (Carbon Forge ADR-0228 D5); the other actions
      // read args.message.
      const repositoryAction = REPOSITORY_ACTIONS[state.action];
      const repositoryMessage =
        repositoryAction === "alert_raise" ||
        repositoryAction === "alert_resolve" ||
        repositoryAction === "alert_heartbeat"
          ? JSON.stringify(args)
          : repositoryAction === "tree_cut" ||
              repositoryAction === "archive_render" ||
              repositoryAction === "archive_deploy_wait"
            ? (args.cut ?? args.message)
            : args.message;
      if (repositoryAction === "archive_deploy_wait") {
        // The step's own limit: the wait's timeout and its activity's margin.
        bound.ownLimit(
          deployWaitTimeoutSeconds(repositoryMessage) +
            DEPLOY_WAIT_MARGIN_SECONDS,
        );
      }
      return await runRepositoryStep(
        repositoryAction,
        repositoryMessage,
        executionId,
        blackboard,
        stateName,
        room,
      );
    }

    case "Human":
      if (!state.prompt) throw new Error("Invalid Human State");

      // Clear any previous signal response so this Human state receives a fresh one.
      humanSignal.clearResponse();

      // The person reads the prompt rendered against the blackboard and the
      // prior states' outputs, as an Agent state's input is rendered.
      const gatePrompt = renderTemplate(state.prompt, blackboard);

      // The answers this gate takes: its input transitions. A gate with none
      // takes any answer and leaves it to its other transitions.
      const inputTransitions = state.transitions.filter((t) =>
        INPUT_CONDITIONS.has(t.condition),
      );
      const timeoutMs = bound.seconds * 1000;

      // What a control of the person's needs to answer the gate: its state,
      // the words it takes (none: any answer) and when it stops waiting, one
      // timeout after its first post. Every post of this visit carries them.
      const gate = {
        state_name: stateName,
        responses: gateResponses(inputTransitions),
        expires_at: new Date(Date.now() + timeoutMs).toISOString(),
      };
      await emit("HumanInputRequested", {
        prompt: gatePrompt,
        default_response: state.default_response,
        ...gate,
      });

      // Signal already registered at aegis_workflow() root — just wait for it,
      // within one timeout however many answers the gate refuses.
      const deadline = Date.now() + timeoutMs;
      for (;;) {
        const remainingMs = deadline - Date.now();
        if (remainingMs > 0) {
          await condition(
            () => humanSignal.getResponse() !== null,
            remainingMs,
          );
        }

        const hr = humanSignal.getResponse();
        const hf = humanSignal.getFeedback();
        const hby = humanSignal.getAnsweredBy();
        humanSignal.clearResponse();

        if (hr === null) {
          if (state.default_response)
            return { response: state.default_response, timeout: true };
          throw new Error("Human input timeout");
        }

        let taken = inputTransitions.length === 0;
        for (const t of inputTransitions) {
          if (
            await evaluateCondition(
              t,
              { response: hr },
              blackboard,
              templatesOf(texts).renderTemplate,
            )
          ) {
            taken = true;
            break;
          }
        }
        if (taken) {
          // The gate's exit names who answered when the signal says so
          // (Zaru ADR-0058 D5n); a timeout above carries no answerer.
          return {
            response: hr,
            ...(hf === undefined ? {} : { feedback: hf }),
            timeout: false,
            ...(hby === undefined ? {} : { answered_by: hby }),
          };
        }

        // A word the gate does not take never leaves it (run `9f279438`,
        // 2026-10-12: "approved" at a yes/no gate completed the run with
        // nothing done). The gate is posted again, opening with the refusal.
        await emit("HumanInputRequested", {
          prompt: `"${hr}" is not an answer this gate takes; answer ${gateWords(inputTransitions)}.\n\n${gatePrompt}`,
          default_response: state.default_response,
          ...gate,
        });
      }

    case "ParallelAgents": {
      if (!state.agents || !state.consensus)
        throw new Error("Invalid ParallelAgents State");
      // Each agent runs to its own run limit; the panel's activity follows
      // the longest of them.
      const agentConfigs: Array<{
        agent: string;
        input: string;
        weight?: number;
        timeoutSeconds: number;
      }> = [];
      for (const a of state.agents) {
        const agent = renderTemplate(a.agent, blackboard);
        agentConfigs.push({
          agent,
          input: renderTemplate(a.input, blackboard),
          weight: a.weight,
          timeoutSeconds: await ask(room, agentRunLimitSecondsActivity, {
            agentId: agent,
            tenantId: blackboard.tenant_id as string | undefined,
          }),
        });
      }
      const panelLimitSeconds = Math.max(
        ...agentConfigs.map((a) => a.timeoutSeconds),
      );
      // The step's own limit: the panel's activity's.
      bound.ownLimit(panelLimitSeconds + AGENT_RUN_LIMIT_MARGIN_SECONDS);
      let parallelResult = await ask(
        room,
        parallelAgentsActivity(panelLimitSeconds),
        {
          agents: agentConfigs,
          judges: state.judges_for_parallel,
          consensus: {
            strategy: state.consensus.strategy,
            threshold: state.consensus.threshold ?? 0.7,
          },
          securityContextName,
          tenantId: blackboard.tenant_id as string | undefined,
          workflowExecutionId: executionId,
        },
      );

      if (state.output_handler) {
        // ParallelAgents has no single agent execution — pass empty string
        // so the orchestrator spawns a standalone output handler execution.
        try {
          const handlerResult = await ask(room, executeOutputHandlerActivity, {
            executionId: "",
            workflowExecutionId: executionId,
            tenantId: (blackboard.tenant_id as string) ?? "",
            finalOutput:
              typeof parallelResult === "string"
                ? parallelResult
                : JSON.stringify(parallelResult),
            handlerConfigJson: JSON.stringify(state.output_handler),
            intent: (blackboard.intent as string) ?? "",
          });
          if (
            handlerResult != null &&
            parallelResult &&
            typeof parallelResult === "object"
          ) {
            parallelResult = { ...parallelResult, output: handlerResult };
          }
        } catch (err) {
          if (state.output_handler.required) {
            throw err;
          }
          // fire-and-forget: log and continue
          console.warn("Optional output handler failed:", err);
        }
      }

      return parallelResult;
    }

    case "ContainerRun": {
      if (!state.container_run_image || !state.container_run_command) {
        throw new Error(
          `Invalid ContainerRun state '${stateName}': missing image or command`,
        );
      }
      mayWaitForStepFiles(bound, [state], stateName, visit);

      const renderedImage = renderTemplate(
        state.container_run_image,
        blackboard,
      );
      const renderedCommand = state.container_run_command
        .map((arg: string) =>
          renderCommandElement(
            arg,
            blackboard,
            state.container_run_shell ?? false,
          ),
        )
        .filter((arg: string) => arg !== "");
      const renderedName = state.container_run_name
        ? renderTemplate(state.container_run_name, blackboard)
        : stateName;
      const renderedWorkdir = state.container_run_workdir
        ? renderTemplate(state.container_run_workdir, blackboard)
        : undefined;

      const crEnv: Record<string, string> = {};
      if (state.container_run_env) {
        for (const [k, v] of Object.entries(state.container_run_env)) {
          crEnv[k] = renderTemplateRaw(String(v), blackboard);
        }
      }

      // ADR-092: inject caller-supplied input fields as INTENT_INPUTS for parametric scripts
      // Only if the workflow didn't already define INTENT_INPUTS in its env section
      if (
        !crEnv["INTENT_INPUTS"] &&
        blackboard.input &&
        typeof blackboard.input === "object"
      ) {
        const inputObj = blackboard.input as Record<string, unknown>;
        if (Object.keys(inputObj).length > 0) {
          crEnv["INTENT_INPUTS"] = JSON.stringify(inputObj);
        }
      }

      await emit("ContainerRunStarted", {
        state_name: stateName,
        name: renderedName,
        image: renderedImage,
      });

      // The step's own limit: its container's timeout on each attempt.
      const crAttempts = state.container_run_retry?.max_attempts ?? 1;
      const crOwnSeconds = durationSeconds(
        state.container_run_resources?.timeout,
      );
      if (crOwnSeconds !== undefined) {
        bound.ownLimit(
          crOwnSeconds * crAttempts + CONTAINER_RUN_MARGIN_SECONDS,
        );
      }

      const { executeContainerRunActivity } = containerRunActivities(
        bound.end,
        taskQueue,
      );
      const crResult = await ask(room, executeContainerRunActivity, {
        execution_id: executionId,
        state_name: stateName,
        name: renderedName,
        image: renderedImage,
        image_pull_policy: state.container_run_image_pull_policy,
        command: renderedCommand,
        env: crEnv,
        workdir: renderedWorkdir,
        volumes: runVolumes(state.container_run_volumes, blackboard),
        resources: containerResourcesWithin(
          state.container_run_resources,
          bound.seconds,
        ),
        registry_credentials: state.container_run_registry_credentials,
        shell: state.container_run_shell ?? false,
        max_attempts: crAttempts,
        tenant_id: (blackboard.tenant_id as string | undefined) || undefined,
        security_context_name: securityContextName,
        workflow_execution_id: executionId,
        network: state.container_run_network,
        cache: renderStepCache(state.cache, (text) =>
          renderCacheKey(text, blackboard),
        ),
        artifacts: state.artifacts,
        // The state's declared user and read-only root (AEGIS ADR-087 D5,
        // aegis-architecture ITEM-7): EXECUTE_CODE runs as 65534:65534.
        run_as_user: state.container_run_run_as_user,
        read_only_root_filesystem:
          state.container_run_read_only_root_filesystem ?? false,
        most_answered: room.answer(),
        own_time_ends_at: bound.ownTimeEndsAt,
      });

      if (crResult.exit_code === 0) {
        await emit("ContainerRunCompleted", {
          state_name: stateName,
          name: renderedName,
          exit_code: crResult.exit_code,
          duration_ms: crResult.duration_ms,
          attempts: crResult.attempts,
        });
      } else {
        await emit("ContainerRunFailed", {
          state_name: stateName,
          name: renderedName,
          exit_code: crResult.exit_code,
          stderr: crResult.stderr,
          duration_ms: crResult.duration_ms,
          attempts: crResult.attempts,
        });
      }

      const crStateResult: ContainerRunStateResult = {
        status: crResult.exit_code === 0 ? "success" : "failed",
        output: {
          exit_code: crResult.exit_code,
          stdout: crResult.stdout,
          stderr: crResult.stderr,
          duration_ms: crResult.duration_ms,
          attempts: crResult.attempts,
          ...(state.cache
            ? {
                cache: {
                  restored_key: crResult.cache_restored_key || null,
                  saved: crResult.cache_saved ?? false,
                },
              }
            : {}),
        },
        exit_code: crResult.exit_code,
        stdout: crResult.stdout,
        stderr: crResult.stderr,
        duration_ms: crResult.duration_ms,
        attempts: crResult.attempts,
      };

      if (state.output_handler) {
        // ContainerRun has no agent execution — pass empty string so the
        // orchestrator spawns a standalone output handler execution.
        try {
          const handlerResult = await ask(room, executeOutputHandlerActivity, {
            executionId: "",
            workflowExecutionId: executionId,
            tenantId: (blackboard.tenant_id as string) ?? "",
            // JSON within JSON: what it weighs can double.
            finalOutput: JSON.stringify(
              fitted(crStateResult, room.answer() / 2),
            ),
            handlerConfigJson: JSON.stringify(state.output_handler),
            intent: (blackboard.intent as string) ?? "",
          });
          if (handlerResult != null) {
            crStateResult.stdout = handlerResult;
            crStateResult.output.stdout = handlerResult;
          }
        } catch (err) {
          if (state.output_handler.required) {
            throw err;
          }
          // fire-and-forget: log and continue
          console.warn("Optional output handler failed:", err);
        }
      }

      return crStateResult;
    }

    case "ParallelContainerRun": {
      if (
        !state.parallel_container_steps ||
        state.parallel_container_steps.length === 0
      ) {
        throw new Error(
          `Invalid ParallelContainerRun state '${stateName}': no steps defined`,
        );
      }
      mayWaitForStepFiles(
        bound,
        state.parallel_container_steps,
        stateName,
        visit,
      );

      // The step's own limit: its longest container's timeout, for each round
      // of steps that `max_parallel` makes. The cache and artifacts of every
      // round but the last are handled before the next one starts.
      const stepCount = state.parallel_container_steps.length;
      const rounds = Math.ceil(
        stepCount / (state.parallel_container_max_parallel ?? stepCount),
      );
      const betweenRounds =
        (rounds - 1) * stepFilesSeconds(state.parallel_container_steps);
      for (const step of state.parallel_container_steps) {
        const own = durationSeconds(step.resources?.timeout);
        if (own !== undefined) {
          bound.ownLimit(
            own * rounds + betweenRounds + CONTAINER_RUN_MARGIN_SECONDS,
          );
        }
      }

      const renderedSteps = state.parallel_container_steps.map((step) => ({
        name: step.name ? renderTemplate(step.name, blackboard) : step.name,
        image: renderTemplate(step.image, blackboard),
        command: step.command.map((arg: string) =>
          renderCommandElement(arg, blackboard, step.shell ?? false),
        ),
        workdir: step.workdir
          ? renderTemplate(step.workdir, blackboard)
          : undefined,
        env: step.env
          ? Object.fromEntries(
              Object.entries(step.env).map(([k, v]) => [
                k,
                renderTemplateRaw(String(v), blackboard),
              ]),
            )
          : undefined,
        volumes: runVolumes(step.volumes, blackboard),
        resources: containerResourcesWithin(step.resources, bound.seconds),
        registry_credentials: step.registry_credentials,
        shell: step.shell,
        network: step.network,
        cache: renderStepCache(step.cache, (text) =>
          renderCacheKey(text, blackboard),
        ),
        artifacts: step.artifacts,
        // The step's declared user and read-only root (AEGIS ADR-087 D5,
        // aegis-architecture ITEM-7), as the ContainerRun path sends them.
        run_as_user: step.run_as_user,
        read_only_root_filesystem: step.read_only_root_filesystem,
      }));

      // One event per step (AEGIS ADR-170): each step started, then each
      // step's own result.
      for (const step of renderedSteps) {
        await emit("ContainerRunStarted", {
          state_name: stateName,
          name: step.name,
          image: step.image,
        });
      }

      const { executeParallelContainerRunActivity } = containerRunActivities(
        bound.end,
        taskQueue,
      );
      const pcrResult = await ask(room, executeParallelContainerRunActivity, {
        execution_id: executionId,
        state_name: stateName,
        steps: renderedSteps,
        completion: state.parallel_container_completion ?? "all_succeed",
        max_parallel: state.parallel_container_max_parallel,
        cancel_on_failure: state.parallel_container_cancel_on_failure,
        securityContextName,
        tenant_id: (blackboard.tenant_id as string | undefined) || undefined,
        most_answered: room.answer(),
        own_time_ends_at: bound.ownTimeEndsAt,
      });

      const byStep = Object.fromEntries(
        pcrResult.results.map((r) => [
          r.name,
          {
            exit_code: r.exit_code,
            stdout: r.stdout,
            stderr: r.stderr,
            duration_ms: r.duration_ms,
          },
        ]),
      );

      for (const result of pcrResult.results) {
        if (result.exit_code === 0) {
          await emit("ContainerRunCompleted", {
            state_name: stateName,
            name: result.name,
            exit_code: result.exit_code,
            duration_ms: result.duration_ms,
          });
        } else {
          await emit("ContainerRunFailed", {
            state_name: stateName,
            name: result.name,
            exit_code: result.exit_code,
            stderr: result.stderr,
            duration_ms: result.duration_ms,
          });
        }
      }

      return {
        status: pcrResult.overall_success ? "success" : "failed",
        overall_success: pcrResult.overall_success,
        completion: pcrResult.completion,
        succeeded: pcrResult.succeeded,
        failed: pcrResult.failed,
        output: byStep,
        results: pcrResult.results,
      };
    }

    case "Subworkflow": {
      if (!state.subworkflow_id) {
        throw new Error(
          `Invalid Subworkflow state '${stateName}': missing subworkflow_id`,
        );
      }
      const childWorkflowId = renderTemplate(state.subworkflow_id, blackboard);
      if (!childWorkflowId || childWorkflowId.trim() === "") {
        throw new Error(
          `Template resolution failed: "${state.subworkflow_id}" resolved to empty string. Check blackboard keys.`,
        );
      }
      const childMode = state.subworkflow_mode ?? "blocking";
      // aegis-architecture ITEM-311: the child's result goes under a key
      // update_blackboard may write, never a reserved key, a mount key or a
      // state's name, and that is refused before the child starts. Only a
      // child that is waited for has a result, and a visit made on an older
      // worker has its child in its history, so it is repeated as it was.
      const resultKey = state.subworkflow_result_key ?? `${stateName}_result`;
      const reserved =
        RESERVED_BLACKBOARD_KEYS.has(resultKey) ||
        drivesAMount(resultKey) ||
        stateNames.includes(resultKey);
      if (
        childMode === "blocking" &&
        reserved &&
        visitTakes("subworkflow-result-key", stateName, visit)
      ) {
        throw new Error(
          `Subworkflow state '${stateName}' cannot write its result to the reserved key '${resultKey}'.`,
        );
      }

      // Evaluate input template if provided
      let childInput: Record<string, any> = {};
      if (state.subworkflow_input) {
        const rendered = renderTemplate(state.subworkflow_input, blackboard);
        try {
          childInput = JSON.parse(rendered);
        } catch {
          childInput = { input: rendered };
        }
      }

      const childExecutionId = uuid4();
      // A run's id is its Temporal workflow id: its events, its cancel and
      // its signals all name it by that (aegis-architecture ITEM-448). A
      // visit made on an older worker keeps the id its history holds.
      const ownRunId = visitTakes("child-run-id", stateName, visit);
      const childRunId = ownRunId
        ? childExecutionId
        : `${childWorkflowId}-${childExecutionId}`;

      try {
        await emit("SubworkflowTriggered", {
          child_execution_id: childExecutionId,
          child_workflow_id: childWorkflowId,
          mode: childMode,
          parent_state_name: stateName,
          parent_execution_id: executionId,
        });
      } catch (error) {
        // The orchestrator records the child when it is told of it, and
        // refuses one that this run may not start, such as one nested too
        // deep. That child failed this state, whose transitions take it. A
        // visit an older worker ended the run on is repeated as it was.
        if (
          CancellationScope.current().consideredCancelled ||
          !visitTakes("subworkflow-refusal-taken", stateName, visit)
        ) {
          throw error;
        }
        const refused = {
          status: "failed",
          error: `the subworkflow '${childWorkflowId}' was not started: ${innermostMessage(error)}`,
        };
        // Never an earlier visit's answer. Only a child that is waited for
        // has a result.
        if (childMode === "blocking") blackboard[resultKey] = refused;
        return refused;
      }

      if (childMode === "blocking") {
        // Use Temporal executeChild — blocks until child completes
        let childResult;
        try {
          const child = {
            workflow_id: childWorkflowId,
            execution_id: childExecutionId,
            input: childInput,
            blackboard: {},
            parent_execution_id: executionId,
            security_context_name: securityContextName,
            tenant_id: blackboard.tenant_id as string | undefined,
            most_answered: room.answer(),
          };
          const wait = room.ask(child, nextTask);
          if (wait) await wait;
          childResult = await workflow.executeChild("aegis_workflow", {
            args: [child],
            workflowId: childRunId,
            // Whatever ends this run ends the child it waits for, and the
            // child tells its own end.
            parentClosePolicy: "REQUEST_CANCEL",
            cancellationType: "WAIT_CANCELLATION_COMPLETED",
          });
        } catch (error) {
          const errMsg = error instanceof Error ? error.message : String(error);
          const tellFailed = () =>
            emit("SubworkflowFailed", {
              child_execution_id: childExecutionId,
              error: errMsg,
              parent_execution_id: executionId,
            });
          // Told of a cancelled run too, whose own end is told after it; an
          // older worker sent nothing here then.
          await (ownRunId
            ? CancellationScope.nonCancellable(tellFailed)
            : tellFailed());
          // A cancel of this run, or its state's bound, ends the state as it
          // ends any other. A child that ended by itself, cancelled or not,
          // failed this state, whose transitions take that (ADR-065 D5). A
          // visit an older worker ended the run on is repeated as it was.
          if (
            CancellationScope.current().consideredCancelled ||
            !visitTakes("subworkflow-error-taken", stateName, visit)
          ) {
            throw error;
          }
          const failed = {
            status: "failed",
            error: `the subworkflow '${childWorkflowId}' failed: ${innermostMessage(error)}`,
          };
          // Never an earlier visit's answer.
          blackboard[resultKey] = failed;
          return failed;
        }

        // Write result to parent blackboard under result_key
        blackboard[resultKey] = childResult;

        await emit("SubworkflowCompleted", {
          child_execution_id: childExecutionId,
          result_key: resultKey,
          parent_execution_id: executionId,
        });

        // A child that did not complete did not do this state's work: one
        // superseded in its concurrency group ends `cancelled`. The state
        // failed, as it does when the child says `failed`, so `on_failure`
        // takes it or the run ends failed. The result key keeps the child's
        // own answer (zaru ITEM-737). A visit made on an older worker went
        // on from such a child, so it is repeated as it was.
        if (
          (childResult?.status === "cancelled" ||
            childResult?.status === "timed_out") &&
          visitTakes("subworkflow-not-completed", stateName, visit)
        ) {
          const ended = `the subworkflow '${childWorkflowId}' ended ${childResult.status}`;
          return {
            ...childResult,
            status: "failed",
            error: childResult.error ? `${ended}: ${childResult.error}` : ended,
          };
        }

        return childResult ?? {};
      } else {
        // Fire-and-forget — start child but don't wait
        const child = {
          workflow_id: childWorkflowId,
          execution_id: childExecutionId,
          input: childInput,
          blackboard: {},
          parent_execution_id: executionId,
          security_context_name: securityContextName,
          tenant_id: blackboard.tenant_id as string | undefined,
        };
        try {
          const wait = room.ask(child, nextTask);
          if (wait) await wait;
          await workflow.startChild("aegis_workflow", {
            args: [child],
            workflowId: childRunId,
            // It outlives this run's own end (ADR-065); a cancel that reaches
            // this run while it runs reaches the child as well.
            parentClosePolicy: "ABANDON",
            cancellationType: "WAIT_CANCELLATION_COMPLETED",
          });
        } catch (error) {
          // The child never started, most often because a cancel came first.
          // The orchestrator has it on record since it was told of it, and
          // ends that record by this. An older worker sent nothing here.
          if (visitTakes("subworkflow-not-started", stateName, visit)) {
            await CancellationScope.nonCancellable(() =>
              emit("SubworkflowFailed", {
                child_execution_id: childExecutionId,
                error: innermostMessage(error),
                parent_execution_id: executionId,
              }),
            );
          }
          throw error;
        }

        return {
          // The state's work is the start. An older worker said no status, so
          // no on_success transition took such a visit; it is repeated so.
          ...(visitTakes("subworkflow-started", stateName, visit)
            ? { status: "success" }
            : {}),
          child_execution_id: childExecutionId,
          mode: "fire_and_forget",
        };
      }
    }

    case "ImageBuild":
      return await runImageBuildStep(
        state,
        stateName,
        executionId,
        blackboard,
        bound,
        buildHost,
        room,
        texts,
        visit,
        taskQueue,
      );

    default:
      throw new Error(`Unknown state kind: ${state.kind}`);
  }
}

/** The transition taken out of a state, or null when none matches. */
async function evaluateTransitions(
  stateName: string,
  transitions: TransitionRule[],
  stateOutput: any,
  blackboard: Blackboard,
  texts: RunTexts,
): Promise<TransitionRule | null> {
  const { renderTemplate } = templatesOf(texts);
  for (const t of transitions) {
    if (await evaluateCondition(t, stateOutput, blackboard, renderTemplate)) {
      return t;
    }
  }
  // A state that routes on its score but carries none has no route: reading
  // the missing score as 0 would send it down score_below on a score it never
  // had, and ending the run here would report it completed. Fail it instead.
  if (
    stateScore(stateOutput) === undefined &&
    transitions.some((t) => SCORE_CONDITIONS.has(t.condition))
  ) {
    throw new Error(
      `State "${stateName}" carries no score for its score transitions`,
    );
  }
  return null;
}

/**
 * The score a state's output carries, wherever it carries it: `score` or
 * `final_score` at its root, or `consensus.score` for a ParallelAgents state.
 * Undefined when it carries none; a missing score is never read as 0 or 1.
 */
function stateScore(output: any): number | undefined {
  for (const candidate of [
    output?.score,
    output?.final_score,
    output?.consensus?.score,
  ]) {
    if (typeof candidate === "number" && Number.isFinite(candidate)) {
      return candidate;
    }
  }
  return undefined;
}

/**
 * The confidence a state's output carries: `confidence` at its root, or
 * `consensus.confidence` for a ParallelAgents state. Undefined when it
 * carries none; a missing confidence is never read as 0.
 */
function stateConfidence(output: any): number | undefined {
  return firstFinite(output?.confidence, output?.consensus?.confidence);
}

function firstFinite(...candidates: unknown[]): number | undefined {
  for (const candidate of candidates) {
    if (typeof candidate === "number" && Number.isFinite(candidate)) {
      return candidate;
    }
  }
  return undefined;
}

/**
 * The conditions that route on a state's score. A state that declares any of
 * them, carries no score and matches no other transition fails its run
 * (AEGIS ADR-017, Update of 2026-10-02).
 */
const SCORE_CONDITIONS: ReadonlySet<TransitionRule["condition"]> = new Set<
  TransitionRule["condition"]
>([
  "score_above",
  "score_below",
  "score_between",
  "score_and_confidence_above",
  "consensus",
]);

/** The transitions that route a Human state on the person's answer. */
const INPUT_CONDITIONS: ReadonlySet<TransitionRule["condition"]> = new Set<
  TransitionRule["condition"]
>(["input_equals", "input_equals_yes", "input_equals_no"]);

/** The words a gate's input transitions take, in their order, each once: ["yes", "no"]. */
function gateResponses(transitions: TransitionRule[]): string[] {
  return [
    ...new Set(
      transitions.map((t) =>
        t.condition === "input_equals_yes"
          ? "yes"
          : t.condition === "input_equals_no"
            ? "no"
            : String(t.value),
      ),
    ),
  ];
}

/** The words a gate's input transitions take, as the person reads them: "yes or no". */
function gateWords(transitions: TransitionRule[]): string {
  const words = gateResponses(transitions);
  return words.length > 1
    ? `${words.slice(0, -1).join(", ")} or ${words[words.length - 1]}`
    : words[0];
}

async function evaluateCondition(
  t: TransitionRule,
  output: any,
  bb: Blackboard,
  renderTemplate: Render,
): Promise<boolean> {
  const resolvedExitCode =
    typeof output?.exit_code === "number"
      ? output.exit_code
      : typeof output?.output?.exit_code === "number"
        ? output.output.exit_code
        : undefined;

  const resolvedStatus = output?.status;

  switch (t.condition) {
    case "always":
      return true;
    case "on_success":
      return (
        resolvedStatus === "completed" ||
        resolvedStatus === "success" ||
        resolvedExitCode === 0 ||
        output?.overall_success === true
      );
    case "on_failure":
      return (
        resolvedStatus === "failed" ||
        resolvedStatus === "error" ||
        (typeof resolvedExitCode === "number" && resolvedExitCode !== 0) ||
        output?.overall_success === false
      );
    case "exit_code_zero":
      return resolvedExitCode === 0;
    case "exit_code_non_zero":
      return typeof resolvedExitCode === "number" && resolvedExitCode !== 0;
    case "exit_code":
      return (
        typeof resolvedExitCode === "number" && resolvedExitCode === t.exit_code
      );
    case "score_above": {
      const s = stateScore(output);
      return s !== undefined && s > (t.threshold || 0);
    }
    case "score_below": {
      const s = stateScore(output);
      return s !== undefined && s < (t.threshold || 1);
    }
    case "score_between": {
      const s = stateScore(output);
      return s !== undefined && s >= (t.min || 0) && s <= (t.max || 1);
    }
    case "confidence_above":
      return (output?.confidence || 0) > (t.threshold || 0);
    case "score_and_confidence_above": {
      const s = stateScore(output);
      const c = stateConfidence(output);
      return (
        s !== undefined &&
        c !== undefined &&
        s > (t.threshold || 0) &&
        c > (t.threshold || 0)
      );
    }
    case "consensus": {
      const consensusScore = firstFinite(
        output?.consensus?.score,
        output?.final_score,
      );
      const consensusConfidence =
        output?.consensus?.confidence ?? output?.confidence ?? 0;
      return (
        consensusScore !== undefined &&
        consensusScore >= (t.threshold || 0) &&
        consensusConfidence >= (t.agreement || 0)
      );
    }
    case "all_approved":
      return (
        Array.isArray(output?.individual_scores) &&
        output.individual_scores.length > 0 &&
        output.individual_scores.every((s: number) => s >= (t.threshold || 0.8))
      );
    case "any_rejected":
      return (
        Array.isArray(output?.individual_scores) &&
        output.individual_scores.some((s: number) => s < (t.threshold || 0.8))
      );
    case "input_equals":
      return output?.response === t.value;
    case "input_equals_yes":
      return ["yes", "y", "1"].includes(String(output?.response).toLowerCase());
    case "input_equals_no":
      return ["no", "n", "0"].includes(String(output?.response).toLowerCase());
    case "custom":
      if (!t.expression) return false;
      try {
        // ITEM-1467: the expression is one parameter of this block, never
        // template source; one that is not evaluates false.
        const tmpl = customTransitionTemplate(t.expression);
        if (tmpl === null) return false;
        return (
          renderTemplate(tmpl, { ...bb, state_output: output }).trim() ===
          "true"
        );
      } catch (err) {
        if (err instanceof TemplateRefused) throw err;
        // If custom handlebar evaluation throws, we assume false to prevent FSM crash
        return false;
      }
    default:
      return false;
  }
}

/** Renders a template against a blackboard. */
type Render = (tmpl: string, ctx: any) => string;

/**
 * The renderers for templates that are used together, such as those of one
 * step: their texts together weigh at most `most` bytes.
 */
function templatesOf(texts: RunTexts, most = MOST_SENT) {
  const use = new TemplateUse(most);

  /**
   * Render a blackboard template strictly. A template that fails (a missing
   * key, or bad syntax) answers the error placeholder `{{ ERROR: <error> }}`
   * and logs the error with its template, so the workflow goes on with a
   * visible failure instead of crashing or silently blanking (AEGIS DEC-31 c3;
   * ADR-031 "Error Handling Strategy"). A template over a limit throws
   * {@link TemplateRefused}, which fails its state.
   */
  const renderStrict = (
    tmpl: string,
    ctx: any,
    noEscape: boolean,
    helpers?: TemplateHelpers,
  ): string => {
    // Expose the full context under a `blackboard` key so workflow YAML templates
    // can reference state results via either `{{EXECUTE_CODE.output.stdout}}` or
    // `{{blackboard.EXECUTE_CODE.output.stdout}}`.
    const enrichedCtx = { ...ctx, blackboard: ctx };
    try {
      return texts.render(tmpl, enrichedCtx, noEscape, use, helpers);
    } catch (err) {
      if (err instanceof TemplateRefused) throw err;
      const error = err instanceof Error ? err.message : String(err);
      workflow.log.error("Template rendering failed", { template: tmpl, error });
      return `{{ ERROR: ${error} }}`;
    }
  };

  const renderTemplate: Render = (tmpl, ctx) => renderStrict(tmpl, ctx, false);

  /**
   * Render a template whose output never reaches HTML or a shell: a container
   * env value (an env map entry) or an argv-mode command element (an argv array
   * entry). Handlebars' default HTML-escaping would turn `&`, `<`, `>`, quotes,
   * backticks and `=` into entities there, corrupting the value and protecting
   * nothing (zaru ITEM-1467). Shell-mode command elements (ADR-050 `sh -c`) keep
   * renderTemplate.
   */
  const renderTemplateRaw: Render = (tmpl, ctx) =>
    renderStrict(tmpl, ctx, true);

  /** A container command element: raw in argv mode, as today in shell mode. */
  const renderCommandElement = (
    tmpl: string,
    ctx: any,
    shell: boolean,
  ): string =>
    shell ? renderTemplate(tmpl, ctx) : renderTemplateRaw(tmpl, ctx);

  /** A cache key, or a restore key: it alone may name files to be hashed. */
  const renderCacheKey: Render = (tmpl, ctx) =>
    renderStrict(tmpl, ctx, false, CACHE_KEY_HELPERS);

  return {
    renderTemplate,
    renderTemplateRaw,
    renderCommandElement,
    renderCacheKey,
  };
}

/** How many levels a declared output may have. */
const MAX_OUTPUT_LEVELS = 100;

/** Whether lists and objects stand at most `most` deep inside each other in
 *  `value`. It goes no deeper itself. */
function hasLevelsWithin(value: unknown, most: number): boolean {
  let level: unknown[] = [value];
  for (let levels = 0; ; levels++) {
    const holders = level.filter(
      (node): node is object => node !== null && typeof node === "object",
    );
    if (holders.length === 0) return true;
    if (levels === most) return false;
    level = [];
    for (const holder of holders) {
      for (const child of Object.values(holder)) level.push(child);
    }
  }
}

/** The list or object that the output `name` is declared to be. Its text comes
 *  from the run's steps, so it is not quoted in the error. */
function readDeclaredOutput(name: string, type: string, text: string): unknown {
  let value: unknown;
  try {
    value = JSON.parse(text);
  } catch {
    throw new Error(
      `the workflow's output "${name}" is declared as ${type}, and its text is not JSON`,
    );
  }
  // A run that an older worker ended with such an output is replayed as it was.
  if (
    !hasLevelsWithin(value, MAX_OUTPUT_LEVELS) &&
    workflow.patched("declared-output-levels")
  ) {
    throw new Error(
      `the workflow's output "${name}" has more than ${MAX_OUTPUT_LEVELS} levels inside each other`,
    );
  }
  return value;
}

/**
 * What a state gives as its output, from the result it left on the
 * blackboard: its `output`, which its output handler's answer has replaced
 * (AEGIS ADR-103), a subworkflow's own final output, or the whole result of a
 * state that has neither.
 */
function effectiveOutput(result: any): unknown {
  if (result === null || typeof result !== "object") return result;
  if (result.final_output !== undefined) return result.final_output;
  return "output" in result ? result.output : result;
}

/**
 * Recursively walk an output_template object, rendering Handlebars leaf strings
 * against the blackboard and coercing values according to output_schema types.
 * `checked` is false for a run that an older worker began: a text that is not
 * the number it is declared to be is NaN there, and the texts in a list stay
 * texts.
 */
function evaluateOutputTemplate(
  template: Record<string, any>,
  schema: Record<string, any> | undefined,
  blackboard: Record<string, any>,
  texts: RunTexts,
  checked: boolean,
): Record<string, any> {
  const { renderTemplate } = templatesOf(texts, MAX_TEXT_LENGTH);

  function numeric(name: string, type: string, value: number): number {
    if (checked && !Number.isFinite(value)) {
      throw new Error(
        `the workflow's output "${name}" is declared as ${type}, and its text is not a number`,
      );
    }
    return value;
  }

  function coerce(
    name: string,
    rendered: string,
    propSchema: Record<string, any> | undefined,
  ): any {
    if (!propSchema || !propSchema.type) return rendered;
    switch (propSchema.type) {
      case "string":
        return rendered;
      case "integer":
        return numeric(name, propSchema.type, parseInt(rendered, 10));
      case "number":
        return numeric(name, propSchema.type, parseFloat(rendered));
      case "boolean":
        return rendered === "true";
      case "object":
      case "array":
        return readDeclaredOutput(name, propSchema.type, rendered);
      default:
        return rendered;
    }
  }

  // No state is left to fail: a template over a limit says so in its place.
  function render(text: string): string {
    try {
      return renderTemplate(text, blackboard);
    } catch (err) {
      if (!(err instanceof TemplateRefused)) throw err;
      workflow.log.error("Template refused", { error: err.message });
      return `{{ ERROR: ${err.message} }}`;
    }
  }

  function walk(
    node: any,
    schemaNode: Record<string, any> | undefined,
    name = "",
  ): any {
    if (typeof node === "string") {
      const rendered = render(node);
      return checked ? coerce(name, rendered, schemaNode) : rendered;
    }
    if (Array.isArray(node)) {
      const items = checked ? schemaNode?.items : undefined;
      return node.map((item, i) => walk(item, items, `${name}/${i}`));
    }
    if (node !== null && typeof node === "object") {
      const result: Record<string, any> = {};
      for (const [key, value] of Object.entries(node)) {
        const propSchema = schemaNode?.properties?.[key] as
          Record<string, any> | undefined;
        if (typeof value === "string") {
          const rendered = render(value);
          result[key] = propSchema
            ? coerce(key, rendered, propSchema)
            : rendered;
        } else {
          result[key] = walk(value, propSchema, key);
        }
      }
      return result;
    }
    return node;
  }

  return walk(template, schema) as Record<string, any>;
}

function parseTimeout(str: string): number {
  const m = str.match(/^(\d+)([smh])$/);
  if (!m) return 60;
  const v = parseInt(m[1]);
  const u = m[2];
  if (u === "m") return v * 60;
  if (u === "h") return v * 3600;
  return v;
}

/** The longest tail of a failed step's stderr, and of its stdout, a failed run's reason quotes. */
const FAILED_STEP_TAIL = 500;

/**
 * What a failed run's reason quotes of the step that failed: the end of its
 * stderr, or its error, and the end of its stdout, where many test tools
 * print what failed. Starts with ": ", or is empty when it wrote neither.
 */
function failedStepSaid(step: Record<string, any>): string {
  const tail = (text: unknown) =>
    lastPart(String(text ?? "").trim(), FAILED_STEP_TAIL);
  const stderr = tail(step.stderr ?? step.output?.stderr ?? step.error);
  const stdout = tail(step.stdout ?? step.output?.stdout);
  if (!stdout) return stderr ? `: ${stderr}` : "";
  return `${stderr ? `: ${stderr}` : ""}; its output ended: ${stdout}`;
}

/**
 * The reason a run fails with when a step failed and no transition took its
 * failure: the state, and how it failed — its exit code, or each failed step
 * of a ParallelContainerRun with its exit code, and the end of what it wrote,
 * or the step's error.
 */
function unroutedFailureReason(state: string, output: unknown): string {
  const reason = `state '${state}' failed and no transition took its failure`;
  const out = (output ?? {}) as Record<string, any>;
  if (Array.isArray(out.results)) {
    const failed = (out.results as Array<Record<string, any>>)
      .filter((r) => typeof r.exit_code === "number" && r.exit_code !== 0)
      .map((r) => `step '${r.name}' exited ${r.exit_code}${failedStepSaid(r)}`);
    return failed.length > 0 ? `${reason}: ${failed.join("; ")}` : reason;
  }
  const exitCode = out.exit_code ?? out.output?.exit_code;
  if (typeof exitCode === "number") {
    return `${reason}: it exited ${exitCode}${failedStepSaid(out)}`;
  }
  return `${reason}${failedStepSaid(out)}`;
}

/**
 * The reason a run that ends in a terminal state saying `outcome: failed`
 * fails with: the state, and the state before it with its exit code and the
 * end of what it wrote when it has them.
 */
function failedOutcomeReason(
  state: string,
  previous: string | null,
  previousOutput: unknown,
): string {
  const reason = `the run ended in state '${state}', which says outcome: failed`;
  if (previous === null) return reason;
  const out = (previousOutput ?? {}) as Record<string, any>;
  const exitCode = out.exit_code ?? out.output?.exit_code;
  const how =
    typeof exitCode === "number"
      ? `exited ${exitCode}`
      : `ended ${typeof out.status === "string" ? out.status : "as it did"}`;
  return `${reason}; state '${previous}' before it ${how}${failedStepSaid(out)}`;
}
