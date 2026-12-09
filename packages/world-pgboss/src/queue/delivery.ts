import { Agent as HttpAgent, request as httpRequest, type IncomingMessage } from "node:http";
import { Agent as HttpsAgent, request as httpsRequest } from "node:https";

export interface DeliveryResult {
  status: number;
  headers: Headers;
  text: string;
}

/**
 * Keep-alive agents with no socket timeout: a step may run as long as the job
 * is held, and only the job's signal ends it. Idle sockets are unref'd by Node
 * and dropped when the server's keep-alive hint runs out.
 */
const httpAgent = new HttpAgent({ keepAlive: true, maxSockets: Number.POSITIVE_INFINITY });
const httpsAgent = new HttpsAgent({ keepAlive: true, maxSockets: Number.POSITIVE_INFINITY });

/** Errors a reused socket raises when the server closed it while idle. */
const STALE_SOCKET_CODES = new Set(["ECONNRESET", "EPIPE"]);

function toHeaders(message: IncomingMessage): Headers {
  const headers = new Headers();
  for (const [name, value] of Object.entries(message.headers)) {
    if (value === undefined) continue;
    for (const item of Array.isArray(value) ? value : [value]) headers.append(name, item);
  }
  return headers;
}

function isStaleSocket(error: unknown): boolean {
  if (typeof error !== "object" || error === null || !("code" in error)) return false;
  return typeof error.code === "string" && STALE_SOCKET_CODES.has(error.code);
}

function post(url: URL, headers: Headers, body: Buffer, signal: AbortSignal, resend: boolean): Promise<DeliveryResult> {
  return new Promise((resolve, reject) => {
    if (signal.aborted) {
      reject(signal.reason);
      return;
    }
    const https = url.protocol === "https:";
    const send = https ? httpsRequest : httpRequest;
    let answered = false;
    const req = send(
      url,
      {
        method: "POST",
        agent: https ? httpsAgent : httpAgent,
        signal,
        headers: { ...Object.fromEntries(headers), "content-length": String(body.length) },
      },
      (res) => {
        answered = true;
        const chunks: Buffer[] = [];
        res.on("data", (chunk: Buffer) => chunks.push(chunk));
        res.on("error", reject);
        res.on("end", () =>
          resolve({
            status: res.statusCode ?? 0,
            headers: toHeaders(res),
            text: Buffer.concat(chunks).toString("utf8"),
          }),
        );
      },
    );
    req.on("error", (error) => {
      // A kept-alive socket the server closed while idle: send once more on a fresh one
      // (https://nodejs.org/api/http.html#requestreusedsocket). Never once an answer started.
      if (resend && !answered && req.reusedSocket && !signal.aborted && isStaleSocket(error)) {
        post(url, headers, body, signal, false).then(resolve, reject);
        return;
      }
      reject(error);
    });
    req.end(body);
  });
}

/**
 * POSTs one delivery and reads the whole answer. No timeout: a step may run as
 * long as the job is held, and only `signal` (the job's expiry) ends it.
 */
export function deliverOverHttp(
  url: URL,
  headers: Headers,
  body: Buffer,
  signal: AbortSignal,
): Promise<DeliveryResult> {
  return post(url, headers, body, signal, true);
}
