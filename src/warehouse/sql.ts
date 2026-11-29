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

export function sqlTimestamp(value: Date | string): string {
  const iso = value instanceof Date ? value.toISOString() : new Date(value).toISOString();
  return `${sqlString(iso)}::TIMESTAMPTZ`;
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
