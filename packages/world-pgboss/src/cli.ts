#!/usr/bin/env node
import { Pool } from "pg";
import { rotateQueueAuthKey } from "./auth-key.js";
import { type WorldConfig, resolveConfig as readConfig } from "./config.js";
import { migrate } from "./migrate.js";

const USAGE = "usage: workflow-world-pgboss migrate | rotate-key";

const COMMANDS: Record<string, (config: WorldConfig) => Promise<string>> = {
  async migrate(config) {
    await migrate(config);
    return `database migrated (schema ${config.schema})`;
  },
  async "rotate-key"(config) {
    if (config.queueAuthKey !== undefined) {
      throw new Error("the queue key comes from WORKFLOW_PGBOSS_QUEUE_AUTH_KEY: change it there");
    }
    const pool = new Pool({ connectionString: config.connectionString, max: 1 });
    pool.on("error", () => undefined);
    try {
      await rotateQueueAuthKey(pool, config.schema);
    } finally {
      await pool.end();
    }
    return `queue key rotated (schema ${config.schema}); running processes now refuse the old one`;
  },
};

function oneLine(error: unknown, secret: string | undefined): string {
  const message = (error instanceof Error ? error.message : String(error)).replace(/\s+/g, " ");
  return secret ? message.replaceAll(secret, "<connection string>") : message;
}

async function main(argv: string[]): Promise<number> {
  const name = argv[0];
  const command = name !== undefined && Object.hasOwn(COMMANDS, name) ? COMMANDS[name] : undefined;
  if (command === undefined || argv.length !== 1) {
    process.stderr.write(`${USAGE}\n`);
    return 1;
  }
  let connectionString: string | undefined;
  try {
    const config = readConfig(process.env);
    connectionString = config.connectionString;
    process.stdout.write(`workflow-world-pgboss: ${await command(config)}\n`);
    return 0;
  } catch (error) {
    process.stderr.write(`workflow-world-pgboss: ${name} failed: ${oneLine(error, connectionString)}\n`);
    return 1;
  }
}

process.exitCode = await main(process.argv.slice(2));
