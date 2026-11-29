import type { WarehouseDialect } from "./types";

/**
 * Redshift VARCHAR string literals cap at 65,535 bytes and the Redshift Data
 * API rejects single SQL statements exceeding 100 KB. Keep individual JSON
 * literals well below both limits.
 */
export const REDSHIFT_MAX_JSON_BYTES = 48_000;
export const REDSHIFT_MAX_SQL_BYTES = 85_000;

export function sqlString(value: string): string {
  return `'${value.replaceAll("'", "''")}'`;
}

export function sqlNullableString(value?: string | null, maxLength?: number): string {
  if (value === null || value === undefined || value === "") return "NULL";
  const bounded = maxLength ? value.slice(0, maxLength) : value;
  return sqlString(bounded);
}

export function toIsoTimestamp(value: Date | string): string {
  return value instanceof Date ? value.toISOString() : new Date(value).toISOString();
}

export function sqlTimestamp(value: Date | string): string {
  return `${sqlString(toIsoTimestamp(value))}::TIMESTAMPTZ`;
}

/**
 * Safely caps JSON payloads for Redshift VARCHAR literals so oversized raw
 * provider responses cannot blow past Redshift's 65,535-byte literal limit.
 */
export function fitJsonForDialect(
  value: unknown,
  dialect: WarehouseDialect,
  maxBytes = REDSHIFT_MAX_JSON_BYTES
): string | null {
  if (value === null || value === undefined) return null;
  const serialized = JSON.stringify(value);
  if (dialect !== "redshift" || Buffer.byteLength(serialized, "utf8") <= maxBytes) {
    return serialized;
  }

  const summary = {
    _truncated: true,
    original_bytes: Buffer.byteLength(serialized, "utf8"),
    keys:
      typeof value === "object" && value !== null && !Array.isArray(value)
        ? Object.keys(value as Record<string, unknown>).slice(0, 50)
        : undefined,
    preview: serialized.slice(0, 1_000),
  };
  return JSON.stringify(summary);
}

export function sqlJson(
  value: unknown,
  dialect: WarehouseDialect,
  maxBytes = REDSHIFT_MAX_JSON_BYTES
): string {
  const serialized = fitJsonForDialect(value, dialect, maxBytes);
  if (serialized === null) return "NULL";
  const literal = sqlString(serialized);
  return dialect === "redshift"
    ? `JSON_PARSE(${literal})`
    : `${literal}::JSONB`;
}

/**
 * Packs Redshift `SELECT ... UNION ALL ...` row expressions into sequential
 * statements whose UTF-8 byte length stays below `maxBytes` (default 85 KB,
 * safely under the Redshift Data API 100 KB statement limit).
 */
export function chunkRedshiftUnionStatements(options: {
  header: string;
  footer: string;
  rows: string[];
  maxBytes?: number;
}): Array<{ sql: string; rowCount: number }> {
  const maxBytes = options.maxBytes ?? REDSHIFT_MAX_SQL_BYTES;
  const overheadBytes = Buffer.byteLength(options.header + options.footer, "utf8");
  const separator = "\nUNION ALL\n";
  const sepBytes = Buffer.byteLength(separator, "utf8");

  const statements: Array<{ sql: string; rowCount: number }> = [];
  let currentRows: string[] = [];
  let currentBytes = overheadBytes;

  const flush = () => {
    if (currentRows.length === 0) return;
    statements.push({
      sql: `${options.header}${currentRows.join(separator)}${options.footer}`,
      rowCount: currentRows.length,
    });
    currentRows = [];
    currentBytes = overheadBytes;
  };

  for (const rowSql of options.rows) {
    const rowBytes = Buffer.byteLength(rowSql, "utf8");
    const projectedBytes =
      currentRows.length === 0
        ? overheadBytes + rowBytes
        : currentBytes + sepBytes + rowBytes;

    if (currentRows.length > 0 && projectedBytes > maxBytes) {
      flush();
    }
    currentRows.push(rowSql);
    currentBytes += (currentRows.length > 1 ? sepBytes : 0) + rowBytes;
  }
  flush();

  return statements;
}
