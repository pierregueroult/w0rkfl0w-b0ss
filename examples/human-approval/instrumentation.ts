/**
 * Starts the World when the server boots: it runs the queue consumer that
 * delivers this process's workflow and step messages. Not on the edge runtime,
 * which cannot open PostgreSQL connections.
 */
export async function register(): Promise<void> {
  if (process.env.NEXT_RUNTIME !== "edge") {
    const { getWorld } = await import("workflow/runtime");
    const world = await getWorld();
    await world.start?.();
  }
}
