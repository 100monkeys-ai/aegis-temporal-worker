/**
 * Whether the server this worker runs on can run a container. Its own
 * orchestrator watches the container engine, the FUSE daemon and the file
 * service, and names the one that is lost on /health/ready.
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

interface Answer {
  /** Core is ready, so this server runs containers. */
  fit: boolean;
  /** What this server lost. */
  lost?: string;
}

/** Neither fit nor lost when core is silent or unfit for another reason. */
async function askCore(): Promise<Answer> {
  const core = process.env.AEGIS_ORCHESTRATOR_URL || "http://localhost:8088";
  try {
    const response = await fetch(`${core}/health/ready`, {
      signal: AbortSignal.timeout(ANSWER_WITHIN_MS),
    });
    const { unfit } = (await response.json()) as { unfit?: string };
    return {
      fit: response.ok,
      ...(HOST_LOST.has(unfit) ? { lost: unfit } : {}),
    };
  } catch (error) {
    logger.debug({ err: error }, "The orchestrator did not say how it is");
    return { fit: false };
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

/** Resolves once core says that this server is fit. */
export async function untilHostRuns(): Promise<void> {
  do {
    await pause(ASK_EVERY_MS);
  } while (!(await askCore()).fit);
}
