import { definePlugin } from "nitro";

/**
 * Starts the World when the server boots: it runs the queue consumer that
 * delivers this process's workflow and step messages.
 */
export default definePlugin(async () => {
  const { getWorld } = await import("workflow/runtime");
  const world = await getWorld();
  await world.start?.();
});
