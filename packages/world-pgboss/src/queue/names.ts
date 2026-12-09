import { worldPurgeTask } from "../vendor/world-postgres/retention.js";

/**
 * pg-boss names allow `/` but not `@`, and a deploymentId allows `@` but not
 * `/`: swapping one for the other keeps two deploymentIds on two queues.
 */
function normalizeDeploymentId(deploymentId: string): string {
  return deploymentId.replaceAll("@", "/");
}

/** The queue of a deployment's runs, or of the unpinned runs without one. */
export function flowQueueName(jobPrefix: string, deploymentId?: string): string {
  if (deploymentId === undefined) return `${jobPrefix}flows`;
  return `${jobPrefix}${normalizeDeploymentId(deploymentId)}_flows`;
}

export function deadLetterQueueName(flowQueue: string): string {
  return `${flowQueue}_dlq`;
}

/** Shared by every deployment of the World, like upstream's purge task. */
export function purgeQueueName(jobPrefix: string): string {
  return worldPurgeTask({ jobPrefix });
}
