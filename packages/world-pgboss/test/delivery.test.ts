import { createServer, type IncomingMessage, type Server } from "node:http";
import { afterEach, expect, test } from "vitest";
import { deliverOverHttp } from "../src/queue/delivery.js";
import { portOf } from "./support/net.js";

let server: Server | undefined;
const noop = (): void => undefined;

async function listen(handler: (req: IncomingMessage, res: import("node:http").ServerResponse) => void): Promise<URL> {
  server = createServer(handler);
  await new Promise<void>((resolve) => server?.listen(0, "127.0.0.1", resolve));
  const port = portOf(server);
  return new URL(`http://127.0.0.1:${port}/.well-known/workflow/v1/flow`);
}

afterEach(async () => {
  server?.closeAllConnections();
  await new Promise<void>((resolve) => server?.close(() => resolve()) ?? resolve());
  server = undefined;
});

test("posts the body and headers and returns the answer", async () => {
  const url = await listen((req, res) => {
    const chunks: Buffer[] = [];
    req.on("data", (c: Buffer) => chunks.push(c));
    req.on("end", () => {
      res.setHeader("x-echo-method", req.method ?? "");
      res.setHeader("x-echo-header", String(req.headers["x-vqs-message-id"]));
      res.statusCode = 202;
      res.end(Buffer.concat(chunks));
    });
  });
  const result = await deliverOverHttp(
    url,
    new Headers({ "x-vqs-message-id": "msg_1" }),
    Buffer.from('{"a":1}'),
    new AbortController().signal,
  );
  expect(result.status).toBe(202);
  expect(result.text).toBe('{"a":1}');
  expect(result.headers.get("x-echo-method")).toBe("POST");
  expect(result.headers.get("x-echo-header")).toBe("msg_1");
});

test("a response whose headers arrive after 6 s is still delivered", async () => {
  const url = await listen((req, res) => {
    req.resume();
    setTimeout(() => res.end('{"timeoutSeconds":1}'), 6_500);
  });
  const result = await deliverOverHttp(url, new Headers(), Buffer.from("{}"), new AbortController().signal);
  expect(result.status).toBe(200);
  expect(result.text).toBe('{"timeoutSeconds":1}');
}, 20_000);

test("aborting the signal ends the request", async () => {
  let closed: () => void = noop;
  const serverSawClose = new Promise<void>((resolve) => {
    closed = resolve;
  });
  const url = await listen((req) => {
    req.resume();
    req.socket.on("close", () => closed());
  });
  const controller = new AbortController();
  const delivery = deliverOverHttp(url, new Headers(), Buffer.from("{}"), controller.signal);
  setTimeout(() => controller.abort(new Error("job expired")), 200);
  // Node ends the request with its own AbortError, the signal's reason as its cause.
  await expect(delivery).rejects.toThrow(/aborted/);
  await serverSawClose;
});

test("an already aborted signal never connects", async () => {
  let connections = 0;
  const url = await listen((_req, res) => {
    connections += 1;
    res.end();
  });
  const controller = new AbortController();
  controller.abort();
  await expect(deliverOverHttp(url, new Headers(), Buffer.from("{}"), controller.signal)).rejects.toThrow(/aborted/);
  expect(connections).toBe(0);
});

test("consecutive deliveries reuse one connection", async () => {
  const url = await listen((req, res) => {
    req.resume();
    req.on("end", () => res.end("{}"));
  });
  let connections = 0;
  server?.on("connection", () => (connections += 1));
  for (let n = 0; n < 3; n++) {
    // oxlint-disable-next-line no-await-in-loop -- one after the other, so each finds the kept-alive socket idle
    await deliverOverHttp(url, new Headers(), Buffer.from("{}"), new AbortController().signal);
  }
  expect(connections).toBe(1);
});

test("a delivery on a reused socket the server resets is sent again once", async () => {
  const served = new WeakMap<object, number>();
  let answered = 0;
  const url = await listen((req, res) => {
    const count = (served.get(req.socket) ?? 0) + 1;
    served.set(req.socket, count);
    // The second request on a kept-alive socket meets a server that already dropped it.
    if (count === 2) {
      req.socket.destroy();
      return;
    }
    req.resume();
    req.on("end", () => {
      answered += 1;
      res.end('{"n":' + answered + "}");
    });
  });
  await deliverOverHttp(url, new Headers(), Buffer.from("{}"), new AbortController().signal);
  const second = await deliverOverHttp(url, new Headers(), Buffer.from("{}"), new AbortController().signal);
  expect(second.text).toBe('{"n":2}');
});
