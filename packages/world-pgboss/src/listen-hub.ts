import { Client, type ClientConfig, escapeIdentifier, type Notification, type Pool } from "pg";
import { cloneClientConfig } from "./vendor/world-postgres/util.js";

/** Names every LISTEN connection of the World in `pg_stat_activity`. */
export const LISTEN_APPLICATION_NAME = "workflow-world-pgboss";
/** How often the connection proves it still listens, and how long a connect or a statement may take. */
const HEARTBEAT_MS = 10_000;
const TIMEOUT_MS = 10_000;
const FIRST_RETRY_MS = 1_000;
const MAX_RETRY_MS = 30_000;

export interface ListenHandlers {
  onNotification(payload: string): void;
  /** The connection dropped: a NOTIFY sent from now until `onReconnect` is lost. */
  onDisconnect?(): void;
  /** The connection is back and LISTENs again. */
  onReconnect?(): void;
}

export interface ListenSubscription {
  close(): Promise<void>;
}

export interface ListenHub {
  /** Rejects when no connection can be opened for a first subscription. */
  subscribe(channel: string, handlers: ListenHandlers): Promise<ListenSubscription>;
}

export interface ListenHubOptions {
  /** Defaults to 10 s. */
  heartbeatMs?: number;
  /** Connect and statement timeout; defaults to 10 s. */
  timeoutMs?: number;
}

const hubs = new WeakMap<Pool, ListenHub>();

/**
 * The one LISTEN connection of `pool`'s database, shared by every channel of the process.
 * Options count only for the call that creates the hub.
 */
export function listenHubFor(pool: Pool, options: ListenHubOptions = {}): ListenHub {
  let hub = hubs.get(pool);
  if (!hub) {
    hub = createListenHub(pool, options);
    hubs.set(pool, hub);
  }
  return hub;
}

interface Subscriber {
  channel: string;
  handlers: ListenHandlers;
}

/** Calls a subscriber's handler; a throwing one must not reach the connection. */
function quietly(call: () => void): void {
  try {
    call();
  } catch {
    // The subscriber's own failure: the connection and the other subscribers carry on.
  }
}

function createListenHub(pool: Pool, options: ListenHubOptions): ListenHub {
  const timeoutMs = options.timeoutMs ?? TIMEOUT_MS;
  const subscribers = new Map<string, Set<Subscriber>>();
  /** Subscribers told of a drop, owed an `onReconnect`. */
  const waiting = new Set<Subscriber>();
  let client: Client | undefined;
  let listened = new Set<string>();
  let connecting: Promise<Client> | undefined;
  let retryTimer: NodeJS.Timeout | undefined;
  let retryMs = FIRST_RETRY_MS;
  let heartbeat: NodeJS.Timeout | undefined;

  function deliver(message: Notification): void {
    for (const subscriber of subscribers.get(message.channel) ?? []) {
      quietly(() => subscriber.handlers.onNotification(message.payload ?? ""));
    }
  }

  async function listen(current: Client, channel: string): Promise<void> {
    if (listened.has(channel)) return;
    await current.query(`LISTEN ${escapeIdentifier(channel)}`);
    if (client === current) listened.add(channel);
  }

  async function open(): Promise<Client> {
    const next = new Client(
      cloneClientConfig(pool.options as ClientConfig, {
        application_name: LISTEN_APPLICATION_NAME,
        keepAlive: true,
        keepAliveInitialDelayMillis: HEARTBEAT_MS,
        connectionTimeoutMillis: timeoutMs,
        query_timeout: timeoutMs,
      }),
    );
    // Without an `error` listener a server-side drop is an uncaught exception.
    next.on("error", () => dropped(next));
    next.on("end", () => dropped(next));
    next.on("notification", deliver);
    try {
      await next.connect();
      // The last subscription closed while this connect was in flight.
      if (subscribers.size === 0) throw new Error("no channel left to listen to");
      client = next;
      listened = new Set();
      // A snapshot: subscriptions can change while each LISTEN is awaited.
      for (const channel of Array.from(subscribers.keys())) {
        // oxlint-disable-next-line no-await-in-loop -- one connection, and the first failed LISTEN must stop the rest
        await listen(next, channel);
      }
    } catch (error) {
      if (client === next) client = undefined;
      next.removeAllListeners("end");
      void next.end().catch(() => undefined);
      throw error;
    }
    retryMs = FIRST_RETRY_MS;
    startHeartbeat();
    // A snapshot: onReconnect may put the subscriber back in waiting.
    for (const subscriber of Array.from(waiting)) {
      waiting.delete(subscriber);
      quietly(() => subscriber.handlers.onReconnect?.());
    }
    return next;
  }

  function connection(): Promise<Client> {
    if (client) return Promise.resolve(client);
    connecting ??= open().finally(() => {
      connecting = undefined;
    });
    return connecting;
  }

  /** Forgets `lost` without waiting for its socket: a silent peer never answers the goodbye. */
  function dropped(lost: Client): void {
    if (client !== lost) return;
    client = undefined;
    listened = new Set();
    stopHeartbeat();
    lost.removeAllListeners("end");
    lost.removeListener("notification", deliver);
    void lost.end().catch(() => undefined);
    for (const group of subscribers.values()) {
      for (const subscriber of group) {
        if (waiting.has(subscriber)) continue;
        waiting.add(subscriber);
        quietly(() => subscriber.handlers.onDisconnect?.());
      }
    }
    scheduleReconnect();
  }

  function scheduleReconnect(): void {
    if (retryTimer || subscribers.size === 0) return;
    retryTimer = setTimeout(() => {
      retryTimer = undefined;
      if (client || subscribers.size === 0) return;
      connection().catch(() => {
        retryMs = Math.min(retryMs * 2, MAX_RETRY_MS);
        scheduleReconnect();
      });
    }, retryMs);
    retryTimer.unref();
  }

  /**
   * An idle LISTEN socket sends nothing, so a flow a NAT or a load balancer dropped
   * without a reset is never noticed: a small statement now and then proves it alive.
   */
  function startHeartbeat(): void {
    if (heartbeat) return;
    heartbeat = setInterval(() => {
      const current = client;
      if (!current) return;
      const expected = [...listened];
      current
        .query<{ n: number }>("SELECT count(*)::int AS n FROM pg_listening_channels() AS c WHERE c = ANY($1::text[])", [
          expected,
        ])
        .then(
          ({ rows }) => {
            if ((rows[0]?.n ?? 0) < expected.length) dropped(current);
          },
          () => dropped(current),
        );
    }, options.heartbeatMs ?? HEARTBEAT_MS);
    heartbeat.unref();
  }

  function stopHeartbeat(): void {
    if (heartbeat) clearInterval(heartbeat);
    heartbeat = undefined;
  }

  /** Ends the connection once no channel is listened; a silent peer gets the timeout, no more. */
  async function shutDown(): Promise<void> {
    if (retryTimer) clearTimeout(retryTimer);
    retryTimer = undefined;
    stopHeartbeat();
    const current = client;
    client = undefined;
    listened = new Set();
    if (!current) return;
    current.removeAllListeners("end");
    let timer: NodeJS.Timeout | undefined;
    await Promise.race([
      current.end().catch(() => undefined),
      new Promise<void>((resolve) => (timer = setTimeout(resolve, timeoutMs))),
    ]);
    clearTimeout(timer);
  }

  async function unsubscribe(subscriber: Subscriber): Promise<void> {
    waiting.delete(subscriber);
    const group = subscribers.get(subscriber.channel);
    if (!group?.delete(subscriber) || group.size > 0) return;
    subscribers.delete(subscriber.channel);
    if (subscribers.size === 0) return shutDown();
    const current = client;
    if (!current || !listened.delete(subscriber.channel)) return;
    // Best effort: a lost connection drops its subscriptions anyway.
    await current.query(`UNLISTEN ${escapeIdentifier(subscriber.channel)}`).catch(() => undefined);
  }

  return {
    async subscribe(channel, handlers) {
      const subscriber: Subscriber = { channel, handlers };
      const group = subscribers.get(channel) ?? new Set();
      group.add(subscriber);
      subscribers.set(channel, group);
      try {
        await listen(await connection(), channel);
      } catch (error) {
        await unsubscribe(subscriber);
        throw error;
      }
      let closed = false;
      return {
        async close() {
          if (closed) return;
          closed = true;
          await unsubscribe(subscriber);
        },
      };
    },
  };
}
