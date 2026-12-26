/**
 * The task queue of this node's own (AEGIS ADR-174 D6). An image built with
 * no publish binding stays in its build host's store as `sha256:<id>`, and
 * every member's worker polls the run's queue, so the run's later states that
 * use that image are sent to a queue only the build host's worker polls:
 * `<queue>@<node id>`. A worker whose node is not named polls none and
 * advertises none, so no state is ever sent to a queue nobody polls.
 */

/** `<queue>@<node>`, or none when the node is not named. */
export function nodeTaskQueue(
  queue: string,
  node: string | undefined,
): string | undefined {
  const id = node?.trim();
  return id ? `${queue}@${id}` : undefined;
}

/** The node a node's own queue names, or none for any other queue. */
export function nodeOfTaskQueue(
  queue: string,
  nodeQueue: string | undefined,
): string | undefined {
  return nodeQueue?.startsWith(`${queue}@`)
    ? nodeQueue.slice(queue.length + 1)
    : undefined;
}

/**
 * `<queue>@image-builds@<tenant>`: the queue only the workers beside the build
 * hosts of `tenant` poll (each host's `spec.image_builds`, AEGIS ADR-174 D2).
 * A run asks there which host takes its image builds, so none is ever sent to
 * a node that would refuse it.
 */
export function imageBuildTaskQueue(queue: string, tenant: string): string {
  return `${queue}@image-builds@${tenant}`;
}

let advertised: string | undefined;

/** Records the node queue this process's worker polls, once it polls it. */
export function advertiseNodeTaskQueue(queue: string | undefined): void {
  advertised = queue;
}

/** The node queue this process's worker polls, if it polls one. */
export function advertisedNodeTaskQueue(): string | undefined {
  return advertised;
}
