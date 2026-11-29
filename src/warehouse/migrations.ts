import { readdirSync, readFileSync } from "node:fs";
import { join } from "node:path";
import { sqlString } from "./sql";
import type { WarehouseClient } from "./types";

/**
 * Splits a SQL migration file into executable statements while stripping `--`
 * line comments outside single-quoted string literals.
 *
 * Stripping comments *before* splitting ensures leading header comments never
 * cause the first statement (e.g. `CREATE SCHEMA IF NOT EXISTS gtm`) to be
 * discarded.
 */
export function parseSqlStatements(sql: string): string[] {
  const statements: string[] = [];
  let current = "";
  let inSingleQuote = false;
  let i = 0;

  while (i < sql.length) {
    const ch = sql[i]!;
    const next = sql[i + 1];

    if (inSingleQuote) {
      current += ch;
      if (ch === "'") {
        if (next === "'") {
          // Escaped quote inside SQL string literal
          current += next;
          i += 2;
          continue;
        }
        inSingleQuote = false;
      }
      i++;
      continue;
    }

    // Strip `-- ...` line comments outside string literals
    if (ch === "-" && next === "-") {
      i += 2;
      while (i < sql.length && sql[i] !== "\n") i++;
      continue;
    }

    if (ch === "'") {
      inSingleQuote = true;
      current += ch;
      i++;
      continue;
    }

    if (ch === ";") {
      const trimmed = current.trim();
      if (trimmed.length > 0) statements.push(trimmed);
      current = "";
      i++;
      continue;
    }

    current += ch;
    i++;
  }

  const trailing = current.trim();
  if (trailing.length > 0) statements.push(trailing);
  return statements;
}

export interface MigrationRunSummary {
  applied: string[];
  skipped: string[];
}

export async function runMigrations(
  client: WarehouseClient,
  migrationsDir: string
): Promise<MigrationRunSummary> {
  const dialect = client.dialect;
  await client.execute("CREATE SCHEMA IF NOT EXISTS gtm", {
    name: `migrate-${dialect}-ensure-schema`,
  });

  const migrationsTableDdl =
    dialect === "redshift"
      ? `
CREATE TABLE IF NOT EXISTS gtm.schema_migrations (
  filename   VARCHAR(255) NOT NULL,
  applied_at TIMESTAMPTZ NOT NULL DEFAULT GETDATE()
)
`.trim()
      : `
CREATE TABLE IF NOT EXISTS gtm.schema_migrations (
  filename   VARCHAR(255) PRIMARY KEY,
  applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
)
`.trim();

  await client.execute(migrationsTableDdl, {
    name: `migrate-${dialect}-ensure-tracking`,
  });

  const existing = await client.query<{ filename: string }>(
    "SELECT filename FROM gtm.schema_migrations",
    { name: `migrate-${dialect}-list-applied` }
  );
  const appliedSet = new Set(existing.map((row) => row.filename));

  const files = readdirSync(migrationsDir)
    .filter((f) => /^\d+.*\.sql$/.test(f))
    .sort();

  const applied: string[] = [];
  const skipped: string[] = [];

  for (const file of files) {
    if (appliedSet.has(file)) {
      skipped.push(file);
      continue;
    }

    const sql = readFileSync(join(migrationsDir, file), "utf8");
    const statements = parseSqlStatements(sql);

    for (const statement of statements) {
      await client.execute(statement, { name: `migrate-${dialect}-${file}` });
    }

    const recordSql =
      dialect === "redshift"
        ? `INSERT INTO gtm.schema_migrations (filename) SELECT ${sqlString(file)} WHERE NOT EXISTS (SELECT 1 FROM gtm.schema_migrations WHERE filename = ${sqlString(file)})`
        : `INSERT INTO gtm.schema_migrations (filename) VALUES ($1) ON CONFLICT (filename) DO NOTHING`;

    await client.execute(recordSql, {
      name: `migrate-${dialect}-record-${file}`,
      params: dialect === "postgres" ? [file] : undefined,
    });

    applied.push(file);
  }

  return { applied, skipped };
}
