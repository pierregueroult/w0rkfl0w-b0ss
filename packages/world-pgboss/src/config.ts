import { isWellFormedQueueAuthKey } from "@workflow/utils";
import { z } from "zod";
import { assertValidDeploymentId, MAX_JOB_PREFIX_LENGTH } from "./vendor/world-postgres/config.js";
import {
  createKeyListResolver,
  type EncryptionKeyEntry,
  type GetEncryptionKeyForRun,
} from "./vendor/world-postgres/encryption.js";

export type WorldMode = "all-in-one" | "producer" | "worker";

export interface WorldConfig {
  connectionString: string;
  schema: string;
  jobPrefix: string;
  deploymentId: string | undefined;
  mode: WorldMode;
  concurrency: number;
  heartbeatSeconds: number;
  expireInSeconds: number;
  monitorIntervalSeconds: number;
  useListenNotify: boolean;
  maxPoolSize: number;
  port: number;
  /** Replaces the key stored in the database; every process of the app must share it. */
  queueAuthKey: string | undefined;
  /** How often a consuming process looks for runs left without a job, and how old such a run must be. */
  recoveryIntervalSeconds: number;
  /**
   * Root keys for end-to-end encryption of workflow payloads, each applying
   * from its `from` time. Every process of the app must share the list.
   */
  encryptionKeys: EncryptionKeyEntry[] | undefined;
  /** Resolves each run's 32-byte key instead of `encryptionKeys`. Option only, not an environment variable. */
  getEncryptionKeyForRun: GetEncryptionKeyForRun | undefined;
  /** Days a finished run's payloads are kept before the retention sweep clears them. Unset: kept. */
  dataRetentionDays: number | undefined;
  /** Days a finished run is kept before the retention sweep deletes it. Unset: kept. */
  metadataRetentionDays: number | undefined;
}

/** A configuration value is invalid; `variable` names the one to fix. */
export class ConfigError extends Error {
  constructor(
    readonly variable: string,
    reason: string,
  ) {
    super(`Invalid ${variable}: ${reason}`);
    this.name = "ConfigError";
  }
}

const MAX_EXPIRE_SECONDS = 14 * 24 * 60 * 60;

function integer(min: number, max: number) {
  return z
    .union([z.number(), z.string().regex(/^\d+$/, "expected an integer").transform(Number)])
    .pipe(z.number().int().min(min).max(max));
}

const flag = z.union([z.boolean(), z.enum(["0", "1", "true", "false"]).transform((v) => v === "1" || v === "true")]);

const schemaName = z
  .string()
  .regex(/^[A-Za-z_][A-Za-z0-9_]{0,62}$/, "expected a bare PostgreSQL identifier")
  .refine((v) => v.toLowerCase() !== "pgboss", {
    message: '"pgboss" is reserved: upstream world-postgres migrations drop it',
  });

const jobPrefix = z
  .string()
  .regex(/^[\w.-]+$/, 'use letters, digits, "_", "." or "-"')
  .max(MAX_JOB_PREFIX_LENGTH);

const KEY_LIST_REASON = "expected a JSON array of { id, from, key } entries with 32-byte base64 keys";
const UPSTREAM_KEYS_PREFIX = /^Invalid Postgres World encryption keys: /;

const keyEntry = z.object({
  id: z.string(),
  from: z.union([z.string(), z.number(), z.date()]),
  key: z.union([z.string(), z.instanceof(Uint8Array), z.null()]),
});

/**
 * A JSON string from the environment, or the list itself as an option. The
 * resolver checks every entry; its messages name an entry's id, never a key.
 * An empty list is refused: it would turn encryption off without a word,
 * which leaving the setting out already does.
 */
const encryptionKeys = z
  .unknown()
  .transform((value, ctx): unknown => {
    if (typeof value !== "string") return value;
    try {
      return JSON.parse(value);
    } catch {
      ctx.addIssue({ code: "custom", message: KEY_LIST_REASON });
      return z.NEVER;
    }
  })
  .pipe(z.array(keyEntry, { error: KEY_LIST_REASON }))
  .superRefine((entries, ctx) => {
    if (entries.length === 0) {
      ctx.addIssue({ code: "custom", message: "the key list is empty; leave it unset to store data unencrypted" });
      return;
    }
    try {
      createKeyListResolver(entries);
    } catch (error) {
      const detail = error instanceof Error ? error.message.replace(UPSTREAM_KEYS_PREFIX, "") : "";
      ctx.addIssue({ code: "custom", message: detail === "" ? KEY_LIST_REASON : `${KEY_LIST_REASON} (${detail})` });
    }
  })
  .optional();

const retentionDays = z
  .union([
    z.number(),
    z
      .string()
      .regex(/^\d+(\.\d+)?$/, "expected a positive number of days")
      .transform(Number),
  ])
  .pipe(z.number().positive("expected a positive number of days").finite())
  .optional();

/** How one field is named in the environment and validated. */
interface FieldSpec<T> {
  variable: string;
  schema: z.ZodType<T>;
}

const FIELDS: { [K in keyof WorldConfig]: FieldSpec<WorldConfig[K]> } = {
  connectionString: { variable: "WORKFLOW_PGBOSS_DATABASE_URL", schema: z.string().min(1, "required") },
  schema: { variable: "WORKFLOW_PGBOSS_SCHEMA", schema: schemaName },
  jobPrefix: { variable: "WORKFLOW_PGBOSS_JOB_PREFIX", schema: jobPrefix },
  deploymentId: { variable: "WORKFLOW_PGBOSS_DEPLOYMENT_ID", schema: z.string().optional() },
  mode: { variable: "WORKFLOW_PGBOSS_MODE", schema: z.enum(["all-in-one", "producer", "worker"]) },
  concurrency: { variable: "WORKFLOW_PGBOSS_CONCURRENCY", schema: integer(1, 1000) },
  heartbeatSeconds: { variable: "WORKFLOW_PGBOSS_HEARTBEAT_SECONDS", schema: integer(10, MAX_EXPIRE_SECONDS) },
  expireInSeconds: { variable: "WORKFLOW_PGBOSS_EXPIRE_SECONDS", schema: integer(1, MAX_EXPIRE_SECONDS) },
  monitorIntervalSeconds: { variable: "WORKFLOW_PGBOSS_MONITOR_SECONDS", schema: integer(1, 3600) },
  useListenNotify: { variable: "WORKFLOW_PGBOSS_LISTEN_NOTIFY", schema: flag },
  // Storage, pg-boss and the queue's LISTEN connection share it: under 4 the storage would get none.
  maxPoolSize: { variable: "WORKFLOW_PGBOSS_MAX_POOL_SIZE", schema: integer(4, 1000) },
  port: { variable: "PORT", schema: integer(1, 65535) },
  recoveryIntervalSeconds: { variable: "WORKFLOW_PGBOSS_RECOVERY_SECONDS", schema: integer(1, 3600) },
  queueAuthKey: {
    variable: "WORKFLOW_PGBOSS_QUEUE_AUTH_KEY",
    schema: z
      .string()
      .refine(isWellFormedQueueAuthKey, "expected 43 base64url characters, as generateQueueAuthKey writes")
      .optional(),
  },
  encryptionKeys: { variable: "WORKFLOW_PGBOSS_ENCRYPTION_KEYS", schema: encryptionKeys },
  getEncryptionKeyForRun: {
    variable: "getEncryptionKeyForRun",
    schema: z.custom<GetEncryptionKeyForRun>((v) => typeof v === "function", "expected a function").optional(),
  },
  dataRetentionDays: { variable: "WORKFLOW_PGBOSS_DATA_RETENTION_DAYS", schema: retentionDays },
  metadataRetentionDays: { variable: "WORKFLOW_PGBOSS_METADATA_RETENTION_DAYS", schema: retentionDays },
};

/** Fields with no environment variable: set through `createWorld()` only. */
const OPTION_ONLY: ReadonlySet<keyof WorldConfig> = new Set(["connectionString", "getEncryptionKeyForRun"]);

/**
 * Upstream variables this World does not read. Set without their own
 * counterpart, they are refused rather than silently ignored: an app moved
 * from `@workflow/world-postgres` would otherwise lose encryption or
 * retention without a word.
 */
const UPSTREAM_ONLY: readonly [upstream: string, own: keyof WorldConfig][] = [
  ["WORKFLOW_POSTGRES_ENCRYPTION_KEYS", "encryptionKeys"],
  ["WORKFLOW_POSTGRES_DATA_RETENTION_DAYS", "dataRetentionDays"],
  ["WORKFLOW_POSTGRES_METADATA_RETENTION_DAYS", "metadataRetentionDays"],
];

type OptionalField =
  | "connectionString"
  | "deploymentId"
  | "queueAuthKey"
  | "encryptionKeys"
  | "getEncryptionKeyForRun"
  | "dataRetentionDays"
  | "metadataRetentionDays";

const DEFAULTS: Omit<WorldConfig, OptionalField> = {
  schema: "workflow_pgboss",
  jobPrefix: "workflow_",
  mode: "all-in-one",
  concurrency: 50,
  heartbeatSeconds: 30,
  expireInSeconds: 3600,
  monitorIntervalSeconds: 10,
  useListenNotify: true,
  maxPoolSize: 10,
  port: 3000,
  recoveryIntervalSeconds: 60,
};

function nonEmpty(value: string | undefined): string | undefined {
  return value === "" ? undefined : value;
}

function parseField<K extends keyof WorldConfig>(key: K, raw: unknown): WorldConfig[K] {
  const { variable, schema } = FIELDS[key];
  const result = schema.safeParse(raw);
  if (!result.success) {
    throw new ConfigError(variable, result.error.issues[0]?.message ?? "invalid value");
  }
  return result.data;
}

/**
 * Reads the World's configuration from `env`, then `overrides`. Throws a
 * {@link ConfigError} naming the variable at fault; the message never repeats
 * the value, so a connection string's password stays out of logs.
 */
export function resolveConfig(env: NodeJS.ProcessEnv, overrides: Partial<WorldConfig> = {}): WorldConfig {
  const base: Record<keyof WorldConfig, unknown> = {
    ...DEFAULTS,
    connectionString: nonEmpty(env.WORKFLOW_PGBOSS_DATABASE_URL) ?? nonEmpty(env.DATABASE_URL),
    deploymentId: undefined,
    queueAuthKey: undefined,
    encryptionKeys: undefined,
    getEncryptionKeyForRun: undefined,
    dataRetentionDays: undefined,
    metadataRetentionDays: undefined,
  };
  /** An override wins over the environment, which wins over the default. */
  const field = <K extends keyof WorldConfig>(key: K): WorldConfig[K] => {
    const override = overrides[key];
    if (override !== undefined) return parseField(key, override);
    const fromEnv = OPTION_ONLY.has(key) ? undefined : nonEmpty(env[FIELDS[key].variable]);
    return parseField(key, fromEnv ?? base[key]);
  };

  // Listed in the order of FIELDS: the first invalid field is the one reported.
  const resolved: WorldConfig = {
    connectionString: field("connectionString"),
    schema: field("schema"),
    jobPrefix: field("jobPrefix"),
    deploymentId: field("deploymentId"),
    mode: field("mode"),
    concurrency: field("concurrency"),
    heartbeatSeconds: field("heartbeatSeconds"),
    expireInSeconds: field("expireInSeconds"),
    monitorIntervalSeconds: field("monitorIntervalSeconds"),
    useListenNotify: field("useListenNotify"),
    maxPoolSize: field("maxPoolSize"),
    port: field("port"),
    recoveryIntervalSeconds: field("recoveryIntervalSeconds"),
    queueAuthKey: field("queueAuthKey"),
    encryptionKeys: field("encryptionKeys"),
    getEncryptionKeyForRun: field("getEncryptionKeyForRun"),
    dataRetentionDays: field("dataRetentionDays"),
    metadataRetentionDays: field("metadataRetentionDays"),
  };
  for (const [upstream, own] of UPSTREAM_ONLY) {
    if (nonEmpty(env[upstream]) !== undefined && resolved[own] === undefined) {
      const variable = FIELDS[own].variable;
      // Moving the keys to our variable would only meet the refusal below.
      const advice =
        own === "encryptionKeys" && resolved.getEncryptionKeyForRun !== undefined
          ? "getEncryptionKeyForRun already gives the keys; remove it"
          : `set ${variable} instead`;
      throw new ConfigError(variable, `${upstream} is set but not read by this World; ${advice}`);
    }
  }
  if (resolved.encryptionKeys !== undefined && resolved.getEncryptionKeyForRun !== undefined) {
    throw new ConfigError(
      FIELDS.encryptionKeys.variable,
      "getEncryptionKeyForRun is also set; give the keys one way only",
    );
  }
  if (resolved.deploymentId !== undefined) {
    try {
      assertValidDeploymentId(resolved.deploymentId, resolved.jobPrefix);
    } catch (error) {
      throw new ConfigError(FIELDS.deploymentId.variable, error instanceof Error ? error.message : String(error));
    }
  }
  return resolved;
}
