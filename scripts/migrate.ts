/**
 * Applies all numbered `sql/<dialect>/*.sql` migrations in lexical order and
 * records applied filenames idempotently in `gtm.schema_migrations`.
 *
 * Usage:
 *   WAREHOUSE_DRIVER=postgres bun run migrate
 *   WAREHOUSE_DRIVER=redshift bun run migrate
 */

import { join } from "node:path";
import { closeWarehouseClient, getWarehouseClient, getWarehouseDialect } from "../src/warehouse";
import { runMigrations } from "../src/warehouse/migrations";

const dialect = getWarehouseDialect();
const migrationsDir = join(process.cwd(), "sql", dialect);
const client = getWarehouseClient();

console.log(`Checking ${dialect} migrations in ${migrationsDir}...`);
try {
  const { applied, skipped } = await runMigrations(client, migrationsDir);
  for (const file of skipped) {
    console.log(`  · ${file} (already applied)`);
  }
  for (const file of applied) {
    console.log(`  ✓ ${file}`);
  }
  console.log(
    `Migrations complete: ${applied.length} applied, ${skipped.length} already up to date.`
  );
} finally {
  await closeWarehouseClient();
}
