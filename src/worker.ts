/**
 * Temporal Worker Initialization
 * Connects to Temporal Server and starts processing workflow/activity tasks
 */

import { NativeConnection, Worker } from "@temporalio/worker";
import { config } from "./config.js";
import { logger } from "./logger.js";
import * as activitiesModule from "./activities/index.js";
import { instrumentActivity } from "./observability/metrics.js";
import { platformConfigFromEnv } from "./platform/config.js";
import { startPlatform } from "./platform/client.js";
import { markReady, waitFor } from "./startup.js";
import {
  advertiseNodeTaskQueue,
  imageBuildTaskQueue,
  nodeTaskQueue,
} from "./placement.js";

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
    const connection = await waitFor(
      `Temporal at ${config.temporal.address}`,
      () => NativeConnection.connect({ address: config.temporal.address }),
    );

    logger.info(
      { address: config.temporal.address },
      "Connected to Temporal Server",
    );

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
          taskQueue: imageBuildTaskQueue(
            config.temporal.taskQueue,
            buildsTenant,
          ),
          activities: {
            chooseBuildHostActivity: activities.chooseBuildHostActivity,
          },
        })
      : undefined;
    if (buildsWorker) {
      logger.info({ tenant: buildsTenant }, "Image build queue worker created");
    }

    // Start worker
    markReady();
    await Promise.all([
      worker.run(),
      ...(nodeWorker ? [nodeWorker.run()] : []),
      ...(buildsWorker ? [buildsWorker.run()] : []),
    ]);

    logger.info("Temporal worker is running");
  } catch (error) {
    logger.error(
      {
        error,
        message: error instanceof Error ? error.message : String(error),
        stack: error instanceof Error ? error.stack : undefined,
      },
      "Failed to start Temporal worker",
    );
    throw error;
  }
}
