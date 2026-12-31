/**
 * The worker's start: what it still waits for, which /health answers, and the
 * wait itself. The database, core's certificate for this worker and Temporal
 * may each come up after it, so none of them ends the process at its first
 * failure: the worker tries again for a stated time, then exits with the
 * reason.
 */
import { logger } from "./logger.js";

/** How long the worker waits for each thing it needs. */
export const START_WAIT_LIMIT_MS = 5 * 60_000;
/** The pause between two attempts. */
export const START_RETRY_MS = 2_000;

let ready = false;
let waitingFor: string | undefined;

/** Whether the worker takes work, and what it waits for when it does not. */
export function startupView(): { ready: boolean; waiting_for?: string } {
  return { ready, ...(waitingFor ? { waiting_for: waitingFor } : {}) };
}

/** Called once every queue's worker is made, just before they poll. */
export function markReady(): void {
  ready = true;
  waitingFor = undefined;
}

/** The worker takes no work until `what`; markReady ends it. */
export function markWaiting(what: string): void {
  ready = false;
  waitingFor = what;
}

function reasonOf(error: unknown): string {
  const { message, code } = (error ?? {}) as {
    message?: string;
    code?: unknown;
  };
  return message || (code === undefined ? String(error) : String(code));
}

/**
 * The answer of `attempt`, tried again every START_RETRY_MS while it fails.
 * One line says what is waited for, and one more each time the reason
 * changes. Once START_WAIT_LIMIT_MS has passed, it throws with the last one.
 */
export async function waitFor<T>(
  what: string,
  attempt: () => Promise<T>,
): Promise<T> {
  const limit_seconds = START_WAIT_LIMIT_MS / 1_000;
  const deadline = Date.now() + START_WAIT_LIMIT_MS;
  let said: string | undefined;
  for (;;) {
    try {
      const answer = await attempt();
      waitingFor = undefined;
      return answer;
    } catch (error) {
      const reason = reasonOf(error);
      markWaiting(what);
      if (Date.now() >= deadline) {
        throw new Error(
          `${what} was not ready within ${limit_seconds} s: ${reason}`,
          { cause: error },
        );
      }
      if (reason !== said) {
        said = reason;
        logger.warn(
          { waiting_for: what, reason, limit_seconds },
          "The worker waits to start",
        );
      }
      await new Promise((resolve) => setTimeout(resolve, START_RETRY_MS));
    }
  }
}
