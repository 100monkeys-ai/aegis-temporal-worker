/**
 * Temporal Worker Initialization
 * Connects to Temporal Server and starts processing workflow/activity tasks
 */

import { type NativeConnection, Worker } from "@temporalio/worker";
import { config } from "./config.js";
import { logger } from "./logger.js";
import * as activitiesModule from "./activities/index.js";
import { instrumentActivity } from "./observability/metrics.js";
import { platformConfigFromEnv } from "./platform/config.js";
import { platformIdentity, startPlatform } from "./platform/client.js";
import { hostLoss, untilHostLost, untilHostRuns } from "./host.js";
import { markReady, markWaiting, waitFor } from "./startup.js";
import {
  advertiseNodeTaskQueue,
  imageBuildTaskQueue,
  nodeTaskQueue,
} from "./placement.js";
import { TemporalConnection } from "./temporal-connection.js";

/**
 * Wrap every exported activity function with Prometheus instrumentation.
 * The label `activity` is the activity TYPE name — i.e. the export key the
 * Temporal Worker registers — so cardinality stays bounded.
 */
function instrumentActivities(
  source: Record<string, unknown>,
): Record<string, unknown> {
  const wrapped: Record<string, unknown> = {};
  for (const [name, value] of Object.entries(source)) {
    if (typeof value === "function") {
      wrapped[name] = instrumentActivity(
        name,
        value as (...args: unknown[]) => Promise<unknown>,
      );
    } else {
      wrapped[name] = value;
    }
  }
  return wrapped;
}

const activities = instrumentActivities(
  activitiesModule as unknown as Record<string, unknown>,
);

/** How long work in hand may take to end once this server is lost. */
export const ENDS_WITHIN_MS = 60_000;

/** Says that this worker takes no work, and what this server lost. */
function rest(lost: string): void {
  markWaiting(`this server to run containers again: ${lost}`);
  logger.error(
    { lost },
    "This server cannot run containers; the worker takes no work until it can",
  );
}

/**
 * Runs `workers` until they end, which answers undefined, or until this
 * server can run no container. Then they are shut down as at any stop of this
 * process, work in hand included, and the answer is what was lost.
 */
async function workUntilHostLost(
  workers: Worker[],
): Promise<string | undefined> {
  const watch = new AbortController();
  const running = Promise.all(workers.map((worker) => worker.run()));
  let limit: NodeJS.Timeout | undefined;
  try {
    const lost = await Promise.race([
      running.then(() => undefined),
      untilHostLost(watch.signal),
    ]);
    if (!lost) return undefined;
    rest(lost);
    for (const worker of workers) {
      if (worker.getState() === "RUNNING") worker.shutdown();
    }
    // A second worker on a queue the first has not left is not known to be
    // allowed; the process that is started again has none.
    const overdue = new Promise<never>((_, reject) => {
      limit = setTimeout(
        () =>
          reject(
            new Error(
              `The work in hand did not end within ${ENDS_WITHIN_MS / 1_000} s of ${lost}`,
            ),
          ),
        ENDS_WITHIN_MS,
      );
    });
    await Promise.race([running, overdue]);
    return lost;
  } finally {
    clearTimeout(limit);
    watch.abort();
  }
}

export async function startWorker(): Promise<void> {
  logger.info("Initializing Temporal worker...");

  try {
    const buildsTenant = config.temporal.imageBuildsTenant?.trim();
    if (buildsTenant && !config.temporal.nodeId?.trim()) {
      throw new Error(
        "AEGIS_IMAGE_BUILDS_TENANT is set without AEGIS_NODE_ID: a build host's worker needs its node's id, which names the queue a run's image builds are sent to",
      );
    }

    // The platform certificate first: a worker that cannot publish a run's
    // events to the orchestrator takes no task (AEGIS ADR-170, ADR-171).
    const platform = platformConfigFromEnv();
    await waitFor("its platform certificate", () => startPlatform(platform));
    logger.info(
      { url: platform.url, certificates: platform.certificates.mode },
      "Platform client ready",
    );

    // Connect to Temporal Server
    const temporal = new TemporalConnection(
      config.temporal.address,
      config.temporal.tls,
      config.temporal.tls ? platformIdentity() : undefined,
    );
    const connected = () =>
      waitFor(`Temporal at ${config.temporal.address}`, () => temporal.open());
    await connected();

    logger.info(
      { address: config.temporal.address },
      "Connected to Temporal Server",
    );

    let lost = await hostLoss();
    if (lost) rest(lost);
    for (;;) {
      if (lost) {
        await untilHostRuns();
        logger.info("This server runs containers again");
      }
      const workers = await createWorkers(await connected(), buildsTenant);
      temporal.follow(workers);
      markReady();
      lost = await workUntilHostLost(workers);
      temporal.follow([]);
      if (!lost) return;
    }
  } catch (error) {
    logger.error(
      {
        error,
        message: error instanceof Error ? error.message : String(error),
        stack: error instanceof Error ? error.stack : undefined,
      },
      "The Temporal worker failed",
    );
    throw error;
  }
}

/** A worker for each queue this process polls. None polls before it runs. */
async function createWorkers(
  connection: NativeConnection,
  buildsTenant: string | undefined,
): Promise<Worker[]> {
  // Create worker pointing to workflows directory
  // Using fileURLToPath for ESM compatibility
  const worker = await Worker.create({
    connection,
    namespace: config.temporal.namespace,
    taskQueue: config.temporal.taskQueue,
    workflowsPath: new URL("./workflows/index.js", import.meta.url).pathname,
    activities,
    maxConcurrentActivityTaskExecutions:
      config.worker.maxConcurrentActivityTaskExecutions,
    maxConcurrentWorkflowTaskExecutions:
      config.worker.maxConcurrentWorkflowTaskExecutions,
    bundlerOptions: {
      // Ignore non-deterministic modules that are imported by dependencies but not used at runtime
      ignoreModules: ["fs", "path", "os", "crypto"],
    },
  });

  logger.info(
    {
      namespace: config.temporal.namespace,
      taskQueue: config.temporal.taskQueue,
    },
    "Temporal worker created successfully",
  );

  // AEGIS ADR-174 D6: an image built with no publish binding stays on this
  // node, so the run's later states that use it are sent to a queue only
  // this node's worker polls. Activities only: the run's workflow tasks stay
  // on the run's queue.
  const nodeQueue = nodeTaskQueue(
    config.temporal.taskQueue,
    config.temporal.nodeId,
  );
  const nodeWorker = nodeQueue
    ? await Worker.create({
        connection,
        namespace: config.temporal.namespace,
        taskQueue: nodeQueue,
        activities,
        maxConcurrentActivityTaskExecutions:
          config.worker.maxConcurrentActivityTaskExecutions,
      })
    : undefined;
  if (nodeQueue) {
    advertiseNodeTaskQueue(nodeQueue);
    logger.info({ taskQueue: nodeQueue }, "Node task queue worker created");
  }

  // Beside a build host, it also answers which host takes a run's image
  // builds, on the queue only its tenant's build hosts poll.
  const buildsWorker = buildsTenant
    ? await Worker.create({
        connection,
        namespace: config.temporal.namespace,
        taskQueue: imageBuildTaskQueue(config.temporal.taskQueue, buildsTenant),
        activities: {
          chooseBuildHostActivity: activities.chooseBuildHostActivity,
        },
      })
    : undefined;
  if (buildsWorker) {
    logger.info({ tenant: buildsTenant }, "Image build queue worker created");
  }

  return [
    worker,
    ...(nodeWorker ? [nodeWorker] : []),
    ...(buildsWorker ? [buildsWorker] : []),
  ];
}
