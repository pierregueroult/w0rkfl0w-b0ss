import { generateQueueAuthKey, setQueueAuthKeySource } from "@workflow/utils";
import { escapeIdentifier, type Pool } from "pg";
import { listenHubFor, type ListenSubscription } from "./listen-hub.js";
import type { AuthKeyReader } from "./queue/queue.js";

const KEY_SOURCE_ID = "workflow-world-pgboss";
const RELOAD_INTERVAL_MS = 1000;
const FIRST_RETRY_MS = 1_000;
const MAX_RETRY_MS = 30_000;
/** Notified by a rotation, with the schema as payload, so running processes read the new key. */
export const KEY_CHANNEL = "workflow_queue_auth_key";

/** Each registration's own source id: two Worlds of one process keep both keys. */
let registrations = 0;

export interface DatabaseQueueAuthKey extends AuthKeyReader {
  /** Stops accepting this key and stops listening for rotations. */
  close(): Promise<void>;
}

function keyTable(schema: string): string {
  return `${escapeIdentifier(schema)}.queue_auth_key`;
}

/**
 * Shares the app's queue key through PostgreSQL: every process of the app
 * reads the same row, so a delivery sent by any of them is accepted by all.
 * The table comes from `migrate`; the first process to start writes the key.
 * A rotation is read at once (NOTIFY), and again whenever the LISTEN
 * connection comes back, since a NOTIFY sent while it was down is lost.
 * A `fixedKey` (from the environment) replaces the row and is never written.
 */
export async function registerDatabaseQueueAuthKey(
  pool: Pool,
  schema: string,
  options: { fixedKey?: string | undefined } = {},
): Promise<DatabaseQueueAuthKey> {
  const sourceId = `${KEY_SOURCE_ID}#${++registrations}`;
  const { fixedKey } = options;
  if (fixedKey !== undefined) {
    const fixed = async () => fixedKey;
    setQueueAuthKeySource(sourceId, { current: () => fixedKey, reload: fixed });
    return {
      current: fixed,
      reload: fixed,
      async close() {
        setQueueAuthKeySource(sourceId, undefined);
      },
    };
  }

  const table = keyTable(schema);
  const readKey = async (): Promise<string> => {
    const { rows } = await pool.query<{ key: string }>(`SELECT key FROM ${table} WHERE id = 1`);
    const row = rows[0];
    if (!row) throw new Error("The queue auth key row is missing");
    return row.key;
  };

  let current = "";
  let lastReload = 0;
  let pending: Promise<string> | undefined;
  /** A refresh asked while a read was in flight: that read may predate the rotation. */
  let stale = false;
  let closed = false;
  let retryTimer: NodeJS.Timeout | undefined;
  let retryMs = FIRST_RETRY_MS;

  /** Reads the row now. A call during a read chains one more read after it, never shares it. */
  const refresh = (): Promise<string> => {
    if (pending) {
      stale = true;
      return pending;
    }
    pending = (async () => {
      try {
        do {
          stale = false;
          // oxlint-disable-next-line no-await-in-loop -- a read asked during this one must start after it
          current = await readKey();
          lastReload = Date.now();
        } while (stale);
        return current;
      } finally {
        pending = undefined;
      }
    })();
    return pending;
  };

  /** At most one read per second: a flood of wrong keys must not flood the database. */
  const reload = (): Promise<string> => {
    if (Date.now() - lastReload < RELOAD_INTERVAL_MS) return Promise.resolve(current);
    return refresh();
  };

  /**
   * After a rotation or a reconnect, the key in memory may be revoked, and a
   * sender holding it never triggers a reload: retry a failed read until it lands.
   */
  const refreshUntilRead = (): void => {
    if (closed) return;
    refresh().then(
      () => {
        retryMs = FIRST_RETRY_MS;
      },
      () => {
        if (closed || retryTimer) return;
        retryTimer = setTimeout(() => {
          retryTimer = undefined;
          refreshUntilRead();
        }, retryMs);
        retryTimer.unref();
        retryMs = Math.min(retryMs * 2, MAX_RETRY_MS);
      },
    );
  };

  // Listen before the first read: a rotation committed in between is then never missed.
  const rotations: ListenSubscription = await listenHubFor(pool).subscribe(KEY_CHANNEL, {
    onNotification: (payload) => {
      if (payload === schema) refreshUntilRead();
    },
    onReconnect: refreshUntilRead,
  });
  try {
    await pool.query(`INSERT INTO ${table} (id, key) VALUES (1, $1) ON CONFLICT (id) DO NOTHING`, [
      generateQueueAuthKey(),
    ]);
    await refresh();
  } catch (error) {
    closed = true;
    await rotations.close();
    throw error;
  }

  setQueueAuthKeySource(sourceId, { current: () => current, reload });
  return {
    current: async () => current,
    reload,
    async close() {
      closed = true;
      if (retryTimer) clearTimeout(retryTimer);
      retryTimer = undefined;
      setQueueAuthKeySource(sourceId, undefined);
      await rotations.close();
    },
  };
}

/**
 * Writes a new queue key and tells every running process of the app, which
 * then refuses the old one. The NOTIFY is sent when the transaction commits.
 */
export async function rotateQueueAuthKey(pool: Pool, schema: string): Promise<void> {
  const client = await pool.connect();
  try {
    await client.query("BEGIN");
    await client.query(
      `INSERT INTO ${keyTable(schema)} (id, key) VALUES (1, $1) ON CONFLICT (id) DO UPDATE SET key = EXCLUDED.key`,
      [generateQueueAuthKey()],
    );
    await client.query("SELECT pg_notify($1, $2)", [KEY_CHANNEL, schema]);
    await client.query("COMMIT");
  } catch (error) {
    await client.query("ROLLBACK").catch(() => undefined);
    throw error;
  } finally {
    client.release();
  }
}
