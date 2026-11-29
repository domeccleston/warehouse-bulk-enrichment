/**
 * Applies all `sql/<dialect>/*.sql` migrations in lexical order.
 *
 * Usage:
 *   WAREHOUSE_DRIVER=postgres bun run migrate
 *   WAREHOUSE_DRIVER=redshift bun run migrate
 */

import { readdirSync, readFileSync } from "node:fs";
import { join } from "node:path";
import { getWarehouseClient, getWarehouseDialect } from "../src/warehouse";

const dialect = getWarehouseDialect();
const migrationsDir = join(process.cwd(), "sql", dialect);
const files = readdirSync(migrationsDir)
  .filter((f) => f.endsWith(".sql"))
  .sort();

const client = getWarehouseClient();

console.log(`Applying ${files.length} ${dialect} migration(s) from ${migrationsDir}...`);
try {
  for (const file of files) {
    const sql = readFileSync(join(migrationsDir, file), "utf8");
    const statements = sql
      .split(/;\s*(?:\r?\n|$)/)
      .map((s) => s.trim())
      .filter((s) => s.length > 0 && !s.startsWith("--"));

    for (const statement of statements) {
      await client.execute(statement, { name: `migrate-${dialect}-${file}` });
    }
    console.log(`  ✓ ${file} (${statements.length} statement(s))`);
  }
} finally {
  await client.close?.();
}
