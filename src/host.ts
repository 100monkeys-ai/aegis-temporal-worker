/**
 * Whether the server this worker runs on can run a container. Its own
 * orchestrator watches the container engine, the FUSE daemon and the file
 * service, and names the one that is lost on /health/ready. There it also says
 * that an operator drains the node (AEGIS ADR-152, Update
 * `node-drain-2027-01-01`): it then still runs containers.
 */
import { logger } from "./logger.js";

/** The pause before each question. */
export const ASK_EVERY_MS = 10_000;
const ANSWER_WITHIN_MS = 5_000;

/** The reasons for `unfit` that mean no container runs here. */
const HOST_LOST: ReadonlySet<unknown> = new Set([
  "podman_unreachable",
  "fuse_daemon_unreachable",
  "file_service_unreachable",
]);

const DRAINED = "draining";

interface Answer {
  /** Core answered. */
  heard: boolean;
  /** Core is ready: the node takes new work. */
  ready: boolean;
  /** An operator drains the node, or it is stopping. */
  drained: boolean;
  /** What this server lost. */
  lost?: string;
}

/** Nothing holds when core is silent or unfit for another reason. */
async function askCore(): Promise<Answer> {
  const core = process.env.AEGIS_ORCHESTRATOR_URL || "http://localhost:8088";
  try {
    const response = await fetch(`${core}/health/ready`, {
      signal: AbortSignal.timeout(ANSWER_WITHIN_MS),
    });
    const { unfit } = (await response.json()) as { unfit?: string };
    return {
      heard: true,
      ready: response.ok,
      drained: unfit === DRAINED,
      ...(HOST_LOST.has(unfit) ? { lost: unfit } : {}),
    };
  } catch (error) {
    logger.debug({ err: error }, "The orchestrator did not say how it is");
    return { heard: false, ready: false, drained: false };
  }
}

/** What this server lost, or undefined where core does not name a loss. */
export async function hostLoss(): Promise<string | undefined> {
  return (await askCore()).lost;
}

/** Resolves after `ms`, or as soon as `signal` aborts. */
function pause(ms: number, signal?: AbortSignal): Promise<void> {
  return new Promise((resolve) => {
    if (signal?.aborted) return resolve();
    const done = () => {
      clearTimeout(timer);
      signal?.removeEventListener("abort", done);
      resolve();
    };
    const timer = setTimeout(done, ms);
    signal?.addEventListener("abort", done);
  });
}

/** What this server lost, once it is lost; undefined once `signal` aborts. */
export async function untilHostLost(
  signal: AbortSignal,
): Promise<string | undefined> {
  for (;;) {
    await pause(ASK_EVERY_MS, signal);
    if (signal.aborted) return undefined;
    const lost = await hostLoss();
    if (lost) return lost;
  }
}

/** Resolves once core says that this server runs containers. */
export async function untilHostRuns(): Promise<void> {
  for (;;) {
    await pause(ASK_EVERY_MS);
    const { ready, drained } = await askCore();
    if (ready || drained) return;
  }
}

/** Whether the node is drained. Throws while core does not answer. */
export async function isDrained(): Promise<boolean> {
  const { heard, drained } = await askCore();
  if (!heard) {
    throw new Error("the orchestrator did not say whether its node is drained");
  }
  return drained;
}

/** True once `holds` does; false once `signal` aborts. */
async function until(
  holds: (answer: Answer) => boolean,
  signal: AbortSignal,
): Promise<boolean> {
  for (;;) {
    await pause(ASK_EVERY_MS, signal);
    if (signal.aborted) return false;
    if (holds(await askCore())) return true;
  }
}

/** True once the node is drained; false once `signal` aborts. */
export const untilDrained = (signal: AbortSignal): Promise<boolean> =>
  until((answer) => answer.drained, signal);

/** True once the node takes new work again; false once `signal` aborts. */
export const untilDrainEnds = (signal: AbortSignal): Promise<boolean> =>
  until((answer) => answer.ready, signal);
