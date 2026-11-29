/**
 * Seeds a local PostgreSQL database with sample `analytics.users` and
 * `analytics.events` tables so Stages 1-3 can be exercised locally.
 *
 * Usage:
 *   DATABASE_URL=postgres://postgres:postgres@localhost:5432/app bun run seed:local
 */

import { readFileSync } from "node:fs";
import { join } from "node:path";
import { closeWarehouseClient, getWarehouseClient, getWarehouseDialect } from "../src/warehouse";
import { parseSqlStatements } from "../src/warehouse/migrations";

const dialect = getWarehouseDialect();
if (dialect !== "postgres") {
  console.error("seed:local only supports WAREHOUSE_DRIVER=postgres");
  process.exit(1);
}

const seedPath = join(process.cwd(), "sql", "postgres", "seed-local.sql");
const sql = readFileSync(seedPath, "utf8");
const statements = parseSqlStatements(sql);
const client = getWarehouseClient();

console.log(`Applying local Postgres seed from ${seedPath}...`);
try {
  for (const statement of statements) {
    await client.execute(statement, { name: "seed-local" });
  }
  const [counts] = await client.query<{ users: string; events: string }>(
    "SELECT (SELECT COUNT(*) FROM analytics.users) AS users, (SELECT COUNT(*) FROM analytics.events) AS events"
  );
  console.log(
    `  ✓ Seeded ${counts?.users ?? 0} users and ${counts?.events ?? 0} events in analytics.*`
  );
} finally {
  await closeWarehouseClient();
}
