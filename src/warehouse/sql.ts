import type { WarehouseDialect } from "./types";

export function sqlString(value: string): string {
  return `'${value.replaceAll("'", "''")}'`;
}

export function sqlNullableString(value?: string | null): string {
  if (value === null || value === undefined || value === "") return "NULL";
  return sqlString(value);
}

export function sqlTimestamp(value: Date | string): string {
  const iso = value instanceof Date ? value.toISOString() : new Date(value).toISOString();
  return `${sqlString(iso)}::TIMESTAMPTZ`;
}

export function sqlJson(value: unknown, dialect: WarehouseDialect): string {
  if (value === null || value === undefined) return "NULL";
  const serialized = sqlString(JSON.stringify(value));
  return dialect === "redshift"
    ? `JSON_PARSE(${serialized})`
    : `${serialized}::JSONB`;
}
