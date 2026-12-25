/**
 * Where a state's activities run (AEGIS ADR-174 D6). An image built with no
 * publish binding stays in its build host's store, named `sha256:<id>`, and
 * the run's later states that use it run on that host. The run records each
 * image its own ImageBuild states built, with the task queue only that host's
 * worker polls ([`recordBuiltImage`]); a later state that names one in a
 * step's image, a service's image or a build argument is sent to that queue,
 * with its services.
 *
 * The record is the run's own and is never on the blackboard (aegis-architecture
 * ITEM-285): the blackboard is seeded from the workflow's `context` and the
 * caller's overrides, so a `task_queue` read from it would let a run send its
 * steps to any node, another tenant's build host among them (DEC-174
 * CLAUSE-1003). The ImageBuild state's output still shows `task_queue`, for
 * the reader only.
 */
import type { WorkflowState } from "../types.js";

/**
 * The run's build host, once one has taken its builds: the queue only that
 * host's worker polls. Every image build of a run goes to one host, since a
 * state that uses two unpushed images runs only where both are.
 */
export interface RunBuildHost {
  task_queue?: string;
  /**
   * Each unpushed image this run's own ImageBuild states built, with its
   * build host's queue: the only record a state is routed on.
   */
  images?: Record<string, string>;
}

/** Record an unpushed image the run's own ImageBuild state built on `queue`. */
export function recordBuiltImage(
  buildHost: RunBuildHost,
  image: string,
  queue: string,
): void {
  if (!image.startsWith("sha256:") || queue === "") return;
  buildHost.images = { ...(buildHost.images ?? {}), [image]: queue };
}

/**
 * How long a build waits for a build host, in seconds: its state's bound less
 * a tenth, at most a minute, so the state fails with the wait's own sentence
 * and not with its timeout.
 */
export function buildHostWaitSeconds(boundSeconds: number): number {
  return Math.max(
    1,
    Math.floor(boundSeconds - Math.min(60, boundSeconds / 10)),
  );
}

/** Whether an activity failed because no worker took it in time. */
export function wasNeverTaken(error: unknown): boolean {
  let current = error;
  for (let depth = 0; depth < 10 && current instanceof Error; depth++) {
    if (
      (current as { timeoutType?: unknown }).timeoutType === "SCHEDULE_TO_START"
    ) {
      return true;
    }
    current = current.cause;
  }
  return false;
}

/** Each unpushed image the run itself built, with its build host's queue. */
export function builtImageQueues(buildHost: RunBuildHost): Map<string, string> {
  return new Map(Object.entries(buildHost.images ?? {}));
}

/** What a state sends that can name an image, rendered. */
export function stateImageTexts(
  state: WorkflowState,
  render: (text: string) => string,
): string[] {
  const texts: string[] = [];
  if (state.container_run_image) texts.push(render(state.container_run_image));
  for (const step of state.parallel_container_steps ?? []) {
    texts.push(render(step.image));
  }
  for (const service of state.services ?? []) {
    texts.push(render(service.image));
  }
  for (const value of Object.values(state.image_build?.build_args ?? {})) {
    texts.push(render(String(value)));
  }
  return texts;
}

/**
 * The queue a state's activities are sent to: its build host's, when what it
 * sends names an unpushed image, and otherwise none, the run's own. A state
 * that names unpushed images of two hosts cannot run on both, and is refused.
 */
export function buildHostQueue(
  stateName: string,
  texts: readonly string[],
  queues: ReadonlyMap<string, string>,
): string | undefined {
  const images = new Map<string, string>();
  for (const [image, queue] of queues) {
    if (!images.has(queue) && texts.some((text) => text.includes(image))) {
      images.set(queue, image);
    }
  }
  if (images.size > 1) {
    throw new Error(
      `state ${stateName} uses unpushed images built on different hosts (${[...images.values()].join(", ")}); an image that is not pushed is used only on the host that built it`,
    );
  }
  return [...images.keys()][0];
}
