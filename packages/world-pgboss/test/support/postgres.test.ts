import { Client } from "pg";
import { expect, test } from "vitest";
import { startPostgres } from "./postgres.js";

test("a disposable PostgreSQL answers SELECT 1", async () => {
  const postgres = await startPostgres();
  const client = new Client({ connectionString: postgres.url });
  await client.connect();
  const { rows } = await client.query<{ one: number }>("SELECT 1 AS one");
  await client.end();
  await postgres.stop();
  expect(rows[0]?.one).toBe(1);
});
