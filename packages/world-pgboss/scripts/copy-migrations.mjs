// tsc does not copy SQL: copy the storage migrations next to the built migrator.
import { cpSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";

const root = join(dirname(fileURLToPath(import.meta.url)), "..");
const from = join(root, "src", "vendor", "world-postgres", "drizzle", "migrations");
const to = join(root, "dist", "vendor", "world-postgres", "drizzle", "migrations");
cpSync(from, to, { recursive: true });
