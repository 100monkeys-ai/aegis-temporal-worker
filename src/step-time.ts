/**
 * The time of a container step, apart from the time its cache and artifacts
 * take. The orchestrator puts a step's cache in before the step starts, and
 * reads the cache and the artifacts out after it ended. A state waits for that
 * beyond its bound. No try of the step starts after the bound, and each is
 * given as its limit what is left until then.
 *
 * Used by the workflow and by its activities, so it imports nothing that the
 * workflow's sandbox lacks.
 */
import type { ContainerResources, StepArtifacts, StepCache } from "./types.js";

/**
 * The longest a step's cache takes, in minutes: to put it in, and after the
 * step to read it out, to store it and to evict older ones. The last three are
 * the orchestrator's own limits (CACHE_READ_WITHIN, CACHE_STORED_WITHIN and
 * CACHE_EVICTED_WITHIN in its step_files.rs): change them together. Past its
 * limit a save is given up and the step's result stands; the rest is for that,
 * since what is under way is waited for and removed: an estimate, not measured.
 */
const CACHE_MINUTES = { put: 5, read: 5, store: 10, evict: 2, spare: 3 };

const CACHE_SECONDS =
  60 *
  (CACHE_MINUTES.put +
    CACHE_MINUTES.read +
    CACHE_MINUTES.store +
    CACHE_MINUTES.evict +
    CACHE_MINUTES.spare);

/**
 * The longest a step's artifacts take, in minutes: the edge host reads them,
 * the orchestrator waits for its turn or for the host, and the host sends
 * them. The three are the orchestrator's defaults (`send_within_secs`,
 * `wait_within_secs` and `send_within_secs` again); a node set to more is not
 * known here. The rest is for checking and storing them, which have no limit:
 * an estimate, not measured.
 */
const ARTIFACTS_MINUTES = { read: 10, wait: 10, send: 10, spare: 5 };

const ARTIFACTS_SECONDS =
  60 *
  (ARTIFACTS_MINUTES.read +
    ARTIFACTS_MINUTES.wait +
    ARTIFACTS_MINUTES.send +
    ARTIFACTS_MINUTES.spare);

/**
 * How long the cache and artifacts of a state's steps may take, in seconds; 0
 * for steps that have neither. The steps run side by side, so the one that
 * needs the most counts.
 */
export function stepFilesSeconds(
  steps: ReadonlyArray<{ cache?: StepCache; artifacts?: StepArtifacts }>,
): number {
  return Math.max(
    0,
    ...steps.map(
      (step) =>
        (step.cache ? CACHE_SECONDS : 0) +
        (step.artifacts ? ARTIFACTS_SECONDS : 0),
    ),
  );
}

/** The failure of an activity whose step has no time of its own left. */
export const STEP_OUT_OF_TIME = "ContainerStepOutOfTime";

/** Whether an activity failed because its step had no time of its own left. */
export function ranOutOfTime(error: unknown): boolean {
  let current = error;
  for (let depth = 0; depth < 10 && current instanceof Error; depth++) {
    if ((current as { type?: unknown }).type === STEP_OUT_OF_TIME) return true;
    current = current.cause;
  }
  return false;
}

/** Whether a step's own time, which ends at `endsAt` if it is given, is over. */
export function isOver(endsAt: number | undefined): boolean {
  return endsAt !== undefined && Date.now() >= endsAt;
}

/**
 * A step's resources for a try that begins now: its timeout, `<n>s` as the
 * workflow writes it, or what is left of the step's own time if that is
 * shorter. As they are when no end is given.
 */
export function resourcesUntil(
  resources: ContainerResources | undefined,
  endsAt: number | undefined,
): ContainerResources | undefined {
  if (endsAt === undefined) return resources;
  const left = Math.max(1, Math.ceil((endsAt - Date.now()) / 1000));
  const own = /^(\d+)s$/.exec(resources?.timeout ?? "");
  const seconds = own ? Math.min(Number(own[1]), left) : left;
  return { ...(resources ?? {}), timeout: `${seconds}s` };
}
