import { describe, expect, it, vi } from "vitest";

vi.mock("@temporalio/workflow", () => ({
  defineSignal: vi.fn((name: string) => ({ signal: name })),
  setHandler: vi.fn(),
  condition: vi.fn(),
  getExternalWorkflowHandle: vi.fn(),
  startChild: vi.fn(),
}));

import {
  groupWorkflowId,
  step,
  type GroupEvent,
  type GroupHold,
  type GroupRequest,
} from "./concurrency-group.js";

/**
 * The mutex's rule (AEGIS ADR-050, Update of 2026-12-19, E4 items 3 and 5),
 * applied to a sequence of requests and releases as the mutex receives them.
 */
function run(events: GroupEvent[]) {
  let hold: GroupHold = { holder: null, waiter: null };
  const sent: Array<{
    to: string;
    kind: string;
    by?: string;
    holder?: string;
  }> = [];
  for (const event of events) {
    const [next, effects] = step("deploy-production", hold, event);
    hold = next;
    for (const e of effects) {
      sent.push({
        to: e.to,
        kind: e.notice.kind,
        ...(e.notice.kind === "superseded" ? { by: e.notice.by } : {}),
        ...(e.notice.kind === "waiting"
          ? { holder: e.notice.holder_execution_id }
          : {}),
      });
    }
  }
  return { hold, sent };
}

const ask = (
  execution_id: string,
  cancel_in_progress = false,
  state_name?: string,
): GroupEvent => ({
  type: "acquire",
  request: {
    execution_id,
    cancel_in_progress,
    ...(state_name !== undefined ? { state_name } : {}),
  } as GroupRequest,
});
const end = (execution_id: string, state_name?: string): GroupEvent => ({
  type: "release",
  execution_id,
  ...(state_name !== undefined ? { state_name } : {}),
});

describe("concurrency groups (ADR-050 E4)", () => {
  it("with cancel_in_progress, a second run supersedes the holder and takes the group", () => {
    const { hold, sent } = run([ask("run-1", true), ask("run-2", true)]);
    expect(sent).toEqual([
      { to: "run-1", kind: "granted" },
      { to: "run-1", kind: "superseded", by: "run-2" },
      { to: "run-2", kind: "granted" },
    ]);
    expect(hold.holder?.execution_id).toBe("run-2");
    expect(hold.waiter).toBeNull();
  });

  it("without it, a second run waits and starts when the first ends", () => {
    const { sent } = run([ask("run-1"), ask("run-2"), end("run-1")]);
    expect(sent).toEqual([
      { to: "run-1", kind: "granted" },
      { to: "run-2", kind: "waiting", holder: "run-1" },
      { to: "run-2", kind: "granted" },
    ]);
  });

  it("of three, the middle waiter ends superseded by the newest, which runs after the first", () => {
    const { hold, sent } = run([
      ask("run-1"),
      ask("run-2"),
      ask("run-3"),
      end("run-1"),
    ]);
    expect(sent).toEqual([
      { to: "run-1", kind: "granted" },
      { to: "run-2", kind: "waiting", holder: "run-1" },
      { to: "run-2", kind: "superseded", by: "run-3" },
      { to: "run-3", kind: "waiting", holder: "run-1" },
      { to: "run-3", kind: "granted" },
    ]);
    expect(hold).toEqual({
      holder: { execution_id: "run-3", cancel_in_progress: false },
      waiter: null,
    });
  });

  it("the group is free once its holder ends with nothing waiting, and a waiter that ends stops waiting", () => {
    expect(run([ask("run-1"), end("run-1")]).hold).toEqual({
      holder: null,
      waiter: null,
    });
    expect(run([ask("run-1"), ask("run-2"), end("run-2")]).hold).toEqual({
      holder: { execution_id: "run-1", cancel_in_progress: false },
      waiter: null,
    });
  });

  it("a state's hold is its own: the run's other release does not free it", () => {
    const { hold, sent } = run([
      ask("run-1", false, "MIGRATE"),
      ask("run-2", false, "MIGRATE"),
      end("run-1"),
    ]);
    expect(sent.at(-1)).toEqual({
      to: "run-2",
      kind: "waiting",
      holder: "run-1",
    });
    expect(hold.holder).toEqual({
      execution_id: "run-1",
      cancel_in_progress: false,
      state_name: "MIGRATE",
    });
  });

  it("a request that already holds, or already waits, is answered again and changes nothing", () => {
    const { hold, sent } = run([
      ask("run-1"),
      ask("run-2"),
      ask("run-1"),
      ask("run-2"),
    ]);
    expect(sent.slice(2)).toEqual([
      { to: "run-1", kind: "granted" },
      { to: "run-2", kind: "waiting", holder: "run-1" },
    ]);
    expect(hold.holder?.execution_id).toBe("run-1");
    expect(hold.waiter?.execution_id).toBe("run-2");
  });

  it("scopes a group to its tenant: one mutex per (tenant, group)", () => {
    expect(groupWorkflowId("tenant-a", "deploy")).not.toBe(
      groupWorkflowId("tenant-b", "deploy"),
    );
  });
});
