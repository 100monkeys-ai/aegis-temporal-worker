/**
 * Concurrency groups (AEGIS ADR-050, Update of 2026-12-19, E4).
 *
 * Each (tenant, group) is one Temporal workflow, a mutex, started by the
 * first run that asks for the group and ended once no run holds it or waits
 * for it. At most one run (or one state of a run) holds a group; a run that
 * asks with `cancel_in_progress` supersedes the holder, any other waits, and
 * at most one waits: a newer waiter supersedes the older one. The holder's
 * run releases the group when it ends, whatever the outcome.
 *
 * `step` is the mutex's whole rule, a pure function of what it holds and
 * what it was asked; the workflow below only applies it and sends the
 * notices it returns.
 */

import * as workflow from "@temporalio/workflow";
import { utf8Bytes } from "../step-outputs.js";

/** A run's (or a run's state's) request for a group. */
export interface GroupRequest {
  execution_id: string;
  /** The state that asks, when the group is a state's; absent for the run's. */
  state_name?: string;
  cancel_in_progress: boolean;
}

/** What the mutex tells a requesting run. */
export type ConcurrencyNotice =
  | { group: string; kind: "granted"; state_name?: string }
  | {
      group: string;
      kind: "waiting";
      state_name?: string;
      holder_execution_id: string;
    }
  | { group: string; kind: "superseded"; state_name?: string; by: string };

/** What the mutex holds. */
export interface GroupHold {
  holder: GroupRequest | null;
  waiter: GroupRequest | null;
}

export type GroupEvent =
  | { type: "acquire"; request: GroupRequest }
  | { type: "release"; execution_id: string; state_name?: string };

/** A notice and the run it goes to. */
export interface GroupEffect {
  to: string;
  notice: ConcurrencyNotice;
}

function sameRequester(
  a: GroupRequest,
  b: { execution_id: string; state_name?: string },
): boolean {
  return (
    a.execution_id === b.execution_id &&
    (a.state_name ?? "") === (b.state_name ?? "")
  );
}

function notice(
  group: string,
  to: GroupRequest,
  rest:
    | { kind: "granted" }
    | { kind: "waiting"; holder_execution_id: string }
    | { kind: "superseded"; by: string },
): GroupEffect {
  return {
    to: to.execution_id,
    notice: {
      group,
      ...(to.state_name !== undefined ? { state_name: to.state_name } : {}),
      ...rest,
    } as ConcurrencyNotice,
  };
}

/** The mutex's rule: what it holds after `event`, and the notices it sends. */
export function step(
  group: string,
  hold: GroupHold,
  event: GroupEvent,
): [GroupHold, GroupEffect[]] {
  if (event.type === "release") {
    if (hold.holder !== null && sameRequester(hold.holder, event)) {
      const next = hold.waiter;
      return [
        { holder: next, waiter: null },
        next === null ? [] : [notice(group, next, { kind: "granted" })],
      ];
    }
    if (hold.waiter !== null && sameRequester(hold.waiter, event)) {
      return [{ holder: hold.holder, waiter: null }, []];
    }
    return [hold, []];
  }

  const request = event.request;
  if (hold.holder === null) {
    return [
      { holder: request, waiter: null },
      [notice(group, request, { kind: "granted" })],
    ];
  }
  // A request already holding or already waiting is answered again.
  if (sameRequester(hold.holder, request)) {
    return [hold, [notice(group, request, { kind: "granted" })]];
  }
  if (hold.waiter !== null && sameRequester(hold.waiter, request)) {
    return [
      hold,
      [
        notice(group, request, {
          kind: "waiting",
          holder_execution_id: hold.holder.execution_id,
        }),
      ],
    ];
  }

  const by = request.execution_id;
  const effects: GroupEffect[] = [];
  if (hold.waiter !== null) {
    effects.push(notice(group, hold.waiter, { kind: "superseded", by }));
  }
  if (request.cancel_in_progress) {
    effects.push(notice(group, hold.holder, { kind: "superseded", by }));
    effects.push(notice(group, request, { kind: "granted" }));
    return [{ holder: request, waiter: null }, effects];
  }
  effects.push(
    notice(group, request, {
      kind: "waiting",
      holder_execution_id: hold.holder.execution_id,
    }),
  );
  return [{ holder: hold.holder, waiter: request }, effects];
}

export const acquireGroupSignal =
  workflow.defineSignal<[GroupRequest]>("acquireGroup");
export const releaseGroupSignal =
  workflow.defineSignal<[string, string?]>("releaseGroup");
export const concurrencyNoticeSignal =
  workflow.defineSignal<[ConcurrencyNotice]>("concurrency");

/** The Temporal workflow id of a tenant's group: one mutex per pair. */
export function groupWorkflowId(tenantId: string, group: string): string {
  return `aegis-concurrency:${tenantId}:${group}`;
}

/**
 * The longest workflow id, in bytes: Temporal is set to it
 * (`limit.maxIDLength`) and takes no longer one.
 */
const MOST_AN_ID = 255;

/** Refuses a group whose rendered name makes no workflow id. */
function checkGroupName(tenantId: string, group: string): void {
  const most = MOST_AN_ID - utf8Bytes(groupWorkflowId(tenantId, ""));
  const has = utf8Bytes(group);
  if (has > most) {
    throw new Error(
      `the concurrency group's name, as this run renders it, may be at most ${most} bytes long; it has ${has}`,
    );
  }
}

export interface ConcurrencyGroupInput {
  tenant_id: string;
  group: string;
  /** The request that started the mutex. */
  first: GroupRequest;
}

/**
 * The mutex of one (tenant, group). It ends once nothing holds the group
 * and nothing waits; the next request starts it again.
 */
export async function aegis_concurrency_group(
  input: ConcurrencyGroupInput,
): Promise<void> {
  const events: GroupEvent[] = [{ type: "acquire", request: input.first }];
  workflow.setHandler(acquireGroupSignal, (request: GroupRequest) => {
    events.push({ type: "acquire", request });
  });
  workflow.setHandler(
    releaseGroupSignal,
    (executionId: string, stateName?: string) => {
      events.push({
        type: "release",
        execution_id: executionId,
        ...(typeof stateName === "string" ? { state_name: stateName } : {}),
      });
    },
  );

  let hold: GroupHold = { holder: null, waiter: null };
  for (;;) {
    while (events.length > 0) {
      const [next, effects] = step(input.group, hold, events.shift()!);
      hold = next;
      for (const effect of effects) {
        try {
          await workflow
            .getExternalWorkflowHandle(effect.to)
            .signal(concurrencyNoticeSignal, effect.notice);
        } catch {
          // A run that is gone holds and waits for nothing.
          events.push({
            type: "release",
            execution_id: effect.to,
            ...(effect.notice.state_name !== undefined
              ? { state_name: effect.notice.state_name }
              : {}),
          });
        }
      }
    }
    if (hold.holder === null && hold.waiter === null) return;
    await workflow.condition(() => events.length > 0);
  }
}

function noticeKey(group: string, stateName?: string): string {
  return `${stateName ?? ""}\u0000${group}`;
}

/**
 * One run's side of its concurrency groups: it asks the mutex, waits for its
 * notice, and releases what it asked for. A supersession cancels the run's
 * scope, so a holder stops where it is and a waiter stops waiting.
 */
export class RunGroups {
  private readonly notices = new Map<string, ConcurrencyNotice>();
  private readonly asked: Array<{
    tenantId: string;
    group: string;
    stateName?: string;
  }> = [];
  private scope: { cancel(): void } | undefined;
  supersededBy: string | undefined;

  constructor(private readonly executionId: string) {
    workflow.setHandler(concurrencyNoticeSignal, (n: ConcurrencyNotice) => {
      this.notices.set(noticeKey(n.group, n.state_name), n);
      if (n.kind === "superseded" && this.supersededBy === undefined) {
        this.supersededBy = n.by;
        this.scope?.cancel();
      }
    });
  }

  /** The scope a supersession cancels: the run's states. */
  cancelsOnSupersession(scope: { cancel(): void }): void {
    this.scope = scope;
    if (this.supersededBy !== undefined) scope.cancel();
  }

  /** The reason a superseded run ends cancelled with. */
  get supersededReason(): string | undefined {
    return this.supersededBy === undefined
      ? undefined
      : `superseded by ${this.supersededBy}`;
  }

  /**
   * Holds `group` for the run (or for `stateName`): true once granted, false
   * once superseded. `onWaiting` is told the holder once, when the run waits.
   */
  async acquire(
    tenantId: string,
    group: string,
    cancelInProgress: boolean,
    onWaiting: (holderExecutionId: string) => Promise<void>,
    stateName?: string,
  ): Promise<boolean> {
    checkGroupName(tenantId, group);
    const key = noticeKey(group, stateName);
    this.notices.delete(key);
    const request: GroupRequest = {
      execution_id: this.executionId,
      cancel_in_progress: cancelInProgress,
      ...(stateName !== undefined ? { state_name: stateName } : {}),
    };
    this.asked.push({
      tenantId,
      group,
      ...(stateName !== undefined ? { stateName } : {}),
    });
    await askGroup(tenantId, group, request);
    let waitingTold = false;
    for (;;) {
      await workflow.condition(() => {
        if (this.supersededBy !== undefined) return true;
        const n = this.notices.get(key);
        return n?.kind === "granted" || (n?.kind === "waiting" && !waitingTold);
      });
      if (this.supersededBy !== undefined) return false;
      const n = this.notices.get(key)!;
      if (n.kind === "granted") return true;
      if (n.kind === "waiting") {
        waitingTold = true;
        await onWaiting(n.holder_execution_id);
      }
    }
  }

  /** Releases what the run (or `stateName`, when given) asked for. */
  async release(stateName?: string): Promise<void> {
    const releasing = this.asked.filter(
      (a) => stateName === undefined || a.stateName === stateName,
    );
    for (const a of releasing) {
      this.asked.splice(this.asked.indexOf(a), 1);
      try {
        await workflow
          .getExternalWorkflowHandle(groupWorkflowId(a.tenantId, a.group))
          .signal(releaseGroupSignal, this.executionId, a.stateName);
      } catch {
        // The mutex has ended: nothing holds the group.
      }
    }
  }
}

/** Starts the group's mutex with `request`, or signals it when it runs. */
async function askGroup(
  tenantId: string,
  group: string,
  request: GroupRequest,
): Promise<void> {
  const workflowId = groupWorkflowId(tenantId, group);
  for (let attempt = 0; attempt < 5; attempt++) {
    try {
      await workflow.startChild("aegis_concurrency_group", {
        workflowId,
        args: [{ tenant_id: tenantId, group, first: request }],
        parentClosePolicy: "ABANDON",
      });
      return;
    } catch (err) {
      if ((err as Error)?.name !== "WorkflowExecutionAlreadyStartedError") {
        throw err;
      }
    }
    try {
      await workflow
        .getExternalWorkflowHandle(workflowId)
        .signal(acquireGroupSignal, request);
      return;
    } catch {
      // The mutex ended between the two: start it again.
    }
  }
  throw new Error(`the concurrency group "${group}" could not be reached`);
}
