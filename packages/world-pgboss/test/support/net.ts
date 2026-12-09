import type { AddressInfo } from "node:net";

/** The TCP port `server` listens on; throws when it is not listening on one. */
export function portOf(server: { address(): AddressInfo | string | null }): number {
  const address = server.address();
  if (address === null || typeof address === "string") throw new Error("the server does not listen on a TCP port");
  return address.port;
}
