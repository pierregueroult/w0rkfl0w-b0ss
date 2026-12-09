import { createHash } from "node:crypto";
import type { ListenHub, ListenSubscription } from "../listen-hub.js";

const FIRST_RETRY_MS = 1_000;
const MAX_RETRY_MS = 30_000;

/**
 * The channel pg-boss 12.41.0 notifies for `schema` (its `notifyChannelSql`):
 * `'pgboss_' || left(encode(sha224(schema), 'hex'), 24)`. The schema is a bare
 * identifier (see config), which pg-boss uses as is.
 */
export function notifyChannel(schema: string): string {
  return `pgboss_${createHash("sha224").update(schema).digest("hex").slice(0, 24)}`;
}

export interface WakeListenerOptions {
  /** The process's shared LISTEN connection. */
  hub: ListenHub;
  channel: string;
  /** A job landed on `queue` and is ready now. */
  onWake(queue: string): void;
  /** The connection came back: notifications sent while it was down are lost. */
  onReconnect(): void;
}

export interface WakeListener {
  start(): Promise<void>;
  close(): Promise<void>;
}

/**
 * LISTENs to pg-boss's channel on the process's shared connection. A NOTIFY is
 * only a hint: polling stays the fallback. A first subscription that fails is
 * retried with a capped backoff, then reported so the caller fetches at once;
 * later drops are the hub's to repair.
 */
export function createWakeListener(options: WakeListenerOptions): WakeListener {
  let subscription: ListenSubscription | undefined;
  let closed = false;
  let retryTimer: NodeJS.Timeout | undefined;
  let retryMs = FIRST_RETRY_MS;

  async function subscribe(): Promise<void> {
    const next = await options.hub.subscribe(options.channel, {
      onNotification: (payload) => {
        if (payload) options.onWake(payload);
      },
      onReconnect: () => options.onReconnect(),
    });
    if (closed) {
      await next.close();
      return;
    }
    subscription = next;
  }

  function scheduleRetry(): void {
    if (closed || retryTimer) return;
    retryTimer = setTimeout(() => {
      retryTimer = undefined;
      subscribe().then(
        () => {
          if (!closed) options.onReconnect();
        },
        () => {
          retryMs = Math.min(retryMs * 2, MAX_RETRY_MS);
          scheduleRetry();
        },
      );
    }, retryMs);
    retryTimer.unref();
  }

  return {
    async start() {
      closed = false;
      try {
        await subscribe();
      } catch {
        // Polling covers the gap until a retry gets the listener back.
        scheduleRetry();
      }
    },
    async close() {
      closed = true;
      if (retryTimer) clearTimeout(retryTimer);
      retryTimer = undefined;
      const current = subscription;
      subscription = undefined;
      await current?.close();
    },
  };
}
