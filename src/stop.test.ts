import { beforeEach, describe, expect, it } from "vitest";
import {
  ApplicationFailure,
  CancelledFailure,
  type Context,
} from "@temporalio/activity";
import { endWorkInHand, endsAtStop, workMayGoOn } from "./stop.js";

/** An activity's context, and what cancels the activity at Temporal. */
function activity() {
  const cancels = new AbortController();
  const beats: unknown[] = [];
  const context = {
    info: { attempt: 2 },
    cancellationSignal: cancels.signal,
    heartbeat: (details: unknown) => beats.push(details),
  } as unknown as Context;
  return { cancels, beats, context: endsAtStop(context) };
}

describe("work in hand", () => {
  beforeEach(() => workMayGoOn());

  it("is ended by a stop, for Temporal to try again elsewhere", () => {
    const { context } = activity();
    expect(context.cancellationSignal.aborted).toBe(false);
    endWorkInHand("podman_unreachable");
    expect(context.cancellationSignal.aborted).toBe(true);
    const reason = context.cancellationSignal.reason as ApplicationFailure;
    expect(reason).toBeInstanceOf(ApplicationFailure);
    expect(reason.nonRetryable).toBeFalsy();
    expect(reason.message).toContain("podman_unreachable");
  });

  it("is still cancelled by Temporal, and keeps the rest of its context", () => {
    const { cancels, beats, context } = activity();
    context.heartbeat("here");
    expect(beats).toEqual(["here"]);
    expect(context.info.attempt).toBe(2);
    const reason = new CancelledFailure("CANCELLED");
    cancels.abort(reason);
    expect(context.cancellationSignal.reason).toBe(reason);
  });

  it("begun after the stop is over goes on", () => {
    endWorkInHand("podman_unreachable");
    workMayGoOn();
    expect(activity().context.cancellationSignal.aborted).toBe(false);
  });
});
