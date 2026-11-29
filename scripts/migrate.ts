/**
 * Applies `sql/<dialect>/001-enrichment-ledger.sql` to the configured warehouse.
 *
 * Usage:
 *   WAREHOUSE_DRIVER=postgres bun run migrate
 *   WAREHOUSE_DRIVER=redshift bun run migrate
 */

import { readFileSync } from "node:fs";
import { join } from "node:path";
import { getWarehouseClient, getWarehouseDialect } from "../src/warehouse";

const dialect = getWarehouseDialect();
const migrationPath = join(
  process.cwd(),
  "sql",
  dialect,
  "001-enrichment-ledger.sql"
);

const sql = readFileSync(migrationPath, "utf8");
const client = getWarehouseClient();

console.log(`Applying ${dialect} ledger migration from ${migrationPath}...`);
try {
  // Split statements cleanly for Redshift Data API (one statement per call)
  const statements = sql
    .split(/;\s*(?:\r?\n|$)/)
    .map((s) => s.trim())
    .filter((s) => s.length > 0 && !s.startsWith("--"));

  for (const statement of statements) {
    await client.execute(statement, { name: `migrate-${dialect}-ledger` });
  }
  console.log(`Done: applied ${statements.length} statement(s) to ${dialect}.`);
} finally {
  await client.close?.();
}
