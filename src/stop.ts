/**
 * How the work in hand ends when this worker stops or its server is lost.
 *
 * A Temporal worker that is shut down takes no more work, and lets the work in
 * hand go on for its `shutdownGraceTime`. Beside a node that an operator
 * drains, that is as long as the work takes (AEGIS ADR-152, Update
 * `node-drain-2027-01-01`, O6). A stop of the process and a lost server end it
 * at once, and that is done here.
 */
import { ApplicationFailure, type Context } from "@temporalio/activity";

let stopped = new AbortController();

/**
 * End every activity in hand. Temporal tries each again, on a worker that can
 * run it: a cancellation would end the step for good.
 */
export function endWorkInHand(why: string): void {
  stopped.abort(
    ApplicationFailure.retryable(
      `The worker ended its work in hand: ${why}`,
      "WorkerShutdown",
    ),
  );
}

/** Activities that begin from now on are not ended by the stop before. */
export function workMayGoOn(): void {
  if (stopped.signal.aborted) stopped = new AbortController();
}

/** `context`, whose signal is aborted by `endWorkInHand` too. */
export function endsAtStop(context: Context): Context {
  const cancelled = context.cancellationSignal as AbortSignal | undefined;
  const signal = cancelled && AbortSignal.any([cancelled, stopped.signal]);
  return new Proxy(context, {
    get(target, name) {
      if (name === "cancellationSignal") return signal;
      const value: unknown = Reflect.get(target, name, target);
      return typeof value === "function" ? value.bind(target) : value;
    },
  });
}
