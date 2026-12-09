import { connect, createServer, type Server, type Socket } from "node:net";
import { portOf } from "./net.js";

/**
 * A TCP relay to PostgreSQL whose open flows can go silent, as behind a NAT that drops them.
 * `connectDelayMs` holds every new flow that long before relaying it, as a slow network does.
 */
export async function startSilencingProxy(
  target: string,
  options: { connectDelayMs?: number } = {},
): Promise<{ url: string; silence(): void; close(): Promise<void> }> {
  const upstream = new URL(target);
  const flows: Socket[][] = [];
  const sockets: Socket[] = [];
  const server: Server = createServer((client) => {
    const db = connect(Number(upstream.port), upstream.hostname);
    client.pause();
    setTimeout(() => {
      client.pipe(db);
      db.pipe(client);
      client.resume();
    }, options.connectDelayMs ?? 0);
    client.on("error", () => undefined);
    db.on("error", () => undefined);
    flows.push([client, db]);
    sockets.push(client, db);
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const port = portOf(server);
  const url = new URL(target);
  url.hostname = "127.0.0.1";
  url.port = String(port);
  return {
    url: url.toString(),
    silence() {
      // No FIN, no RST: the flow just stops carrying bytes.
      for (const [client, db] of flows.splice(0)) {
        client.unpipe(db);
        db.unpipe(client);
        client.pause();
        db.pause();
      }
    },
    async close() {
      for (const socket of sockets) socket.destroy();
      await new Promise<void>((resolve) => server.close(() => resolve()));
    },
  };
}
