import { definePlugin } from "nitro";

/**
 * Starts the World when the server boots. In worker mode it runs the queue
 * consumer that delivers workflow and step messages to this process; in
 * producer mode it only checks the database and the queues, and consumes nothing.
 */
export default definePlugin(async () => {
  const { getWorld } = await import("workflow/runtime");
  const world = await getWorld();
  await world.start?.();
});
