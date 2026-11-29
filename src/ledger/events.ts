import { createHash } from "node:crypto";
import { getWarehouseClient } from "../warehouse";
import {
  fitJsonForDialect,
  REDSHIFT_MAX_SQL_BYTES,
  sqlJson,
  sqlNullableString,
  sqlString,
  sqlTimestamp,
} from "../warehouse/sql";
import type { WarehouseClient, WarehouseDialect } from "../warehouse/types";

export type EnrichmentEntityType = "company" | "person";
export type EnrichmentOutcome = "completed" | "no_data" | "failed";

export interface EnrichmentLedgerEvent<TNormalized = unknown, TRaw = unknown> {
  entityType: EnrichmentEntityType;
  entityKey: string;
  crmRecordId?: string | null;
  provider: "parallel";
  operation: "company_profile" | "person_profile";
  requestedAt?: Date | string | null;
  completedAt: Date | string;
  outcome: EnrichmentOutcome;
  normalizedPayload?: TNormalized | null;
  rawPayload?: TRaw | null;
  sourceRunId: string;
  schemaVersion?: number;
}

export interface LedgerWriteResult {
  eventId: string;
  status: "written" | "skipped";
}

export interface BatchSqlStatement {
  sql: string;
  params?: unknown[];
  rowCount: number;
}

const POSTGRES_BATCH_SIZE = 100;

function canonicalKey(type: EnrichmentEntityType, value: string): string {
  const key = value.trim().toLowerCase();
  if (!key) throw new Error(`Empty ${type} enrichment key`);
  return key;
}

export function enrichmentDedupeKey(event: EnrichmentLedgerEvent): string {
  return [
    event.provider,
    event.operation,
    event.entityType,
    canonicalKey(event.entityType, event.entityKey),
    event.sourceRunId,
  ].join(":");
}

export function enrichmentEventId(event: EnrichmentLedgerEvent): string {
  return createHash("sha256").update(enrichmentDedupeKey(event)).digest("hex");
}

function toIsoTimestamp(value: Date | string): string {
  return value instanceof Date ? value.toISOString() : new Date(value).toISOString();
}

function redshiftSelectRow(event: EnrichmentLedgerEvent): string {
  const eventId = enrichmentEventId(event);
  const dedupeKey = enrichmentDedupeKey(event);
  const entityKey = canonicalKey(event.entityType, event.entityKey);
  const requestedAt = event.requestedAt
    ? sqlTimestamp(event.requestedAt)
    : "NULL::TIMESTAMPTZ";
  const completedAt = sqlTimestamp(event.completedAt);
  const normalized = sqlJson(event.normalizedPayload, "redshift");
  const raw = sqlJson(event.rawPayload, "redshift");
  const schemaVersion = event.schemaVersion ?? 1;

  return `SELECT ${sqlString(eventId)} AS event_id, ${sqlString(dedupeKey)} AS dedupe_key, ${sqlString(event.entityType)} AS entity_type, ${sqlString(entityKey)} AS entity_key, ${sqlNullableString(event.crmRecordId)}::VARCHAR(128) AS crm_record_id, ${sqlString(event.provider)} AS provider, ${sqlString(event.operation)} AS operation, ${requestedAt} AS requested_at, ${completedAt} AS completed_at, ${sqlString(event.outcome)} AS outcome, ${normalized} AS normalized_payload, ${raw} AS raw_payload, ${sqlString(event.sourceRunId)} AS source_run_id, ${schemaVersion} AS schema_version`;
}

/**
 * Builds an idempotent SQL upsert for a single enrichment event.
 */
export function buildLedgerUpsertSql(
  event: EnrichmentLedgerEvent,
  dialect: WarehouseDialect
): string {
  const eventId = enrichmentEventId(event);
  const dedupeKey = enrichmentDedupeKey(event);
  const entityKey = canonicalKey(event.entityType, event.entityKey);
  const requestedAt = event.requestedAt
    ? sqlTimestamp(event.requestedAt)
    : "NULL::TIMESTAMPTZ";
  const completedAt = sqlTimestamp(event.completedAt);
  const normalized = sqlJson(event.normalizedPayload, dialect);
  const raw = sqlJson(event.rawPayload, dialect);
  const schemaVersion = event.schemaVersion ?? 1;

  if (dialect === "postgres") {
    return `
INSERT INTO gtm.enrichment_events (
  event_id, dedupe_key, entity_type, entity_key, crm_record_id,
  provider, operation, requested_at, completed_at, outcome,
  normalized_payload, raw_payload, source_run_id, schema_version
) VALUES (
  ${sqlString(eventId)},
  ${sqlString(dedupeKey)},
  ${sqlString(event.entityType)},
  ${sqlString(entityKey)},
  ${sqlNullableString(event.crmRecordId)},
  ${sqlString(event.provider)},
  ${sqlString(event.operation)},
  ${requestedAt},
  ${completedAt},
  ${sqlString(event.outcome)},
  ${normalized},
  ${raw},
  ${sqlString(event.sourceRunId)},
  ${schemaVersion}
)
ON CONFLICT (event_id) DO NOTHING;
`.trim();
  }

  return `
INSERT INTO gtm.enrichment_events (
  event_id, dedupe_key, entity_type, entity_key, crm_record_id,
  provider, operation, requested_at, completed_at, outcome,
  normalized_payload, raw_payload, source_run_id, schema_version
)
SELECT
  source.event_id, source.dedupe_key, source.entity_type, source.entity_key,
  source.crm_record_id, source.provider, source.operation, source.requested_at,
  source.completed_at, source.outcome, source.normalized_payload, source.raw_payload,
  source.source_run_id, source.schema_version
FROM (
  ${redshiftSelectRow(event)}
) AS source
WHERE NOT EXISTS (
  SELECT 1 FROM gtm.enrichment_events existing WHERE existing.event_id = source.event_id
);
`.trim();
}

/**
 * Builds chunked batch upsert statements:
 * - Postgres: parameterized multi-row `INSERT ... ON CONFLICT DO NOTHING` (100 rows/chunk).
 * - Redshift: size-bounded `INSERT ... SELECT ... WHERE NOT EXISTS` staying safely
 *   under the 100 KB Data API SQL limit and 64 KB VARCHAR literal limit.
 */
export function buildLedgerBatchUpsert(
  events: EnrichmentLedgerEvent[],
  dialect: WarehouseDialect,
  options: { postgresBatchSize?: number; redshiftMaxSqlBytes?: number } = {}
): BatchSqlStatement[] {
  if (events.length === 0) return [];

  // Deduplicate within the batch by deterministic event_id
  const uniqueById = new Map<string, EnrichmentLedgerEvent>();
  for (const event of events) {
    uniqueById.set(enrichmentEventId(event), event);
  }
  const deduped = [...uniqueById.values()];

  if (dialect === "postgres") {
    const chunkSize = Math.max(1, options.postgresBatchSize ?? POSTGRES_BATCH_SIZE);
    const statements: BatchSqlStatement[] = [];

    for (let i = 0; i < deduped.length; i += chunkSize) {
      const slice = deduped.slice(i, i + chunkSize);
      const params: unknown[] = [];
      const rowPlaceholders: string[] = [];

      for (const event of slice) {
        const base = params.length;
        const eventId = enrichmentEventId(event);
        const dedupeKey = enrichmentDedupeKey(event);
        const entityKey = canonicalKey(event.entityType, event.entityKey);

        params.push(
          eventId,
          dedupeKey,
          event.entityType,
          entityKey,
          event.crmRecordId ?? null,
          event.provider,
          event.operation,
          event.requestedAt ? toIsoTimestamp(event.requestedAt) : null,
          toIsoTimestamp(event.completedAt),
          event.outcome,
          fitJsonForDialect(event.normalizedPayload, "postgres"),
          fitJsonForDialect(event.rawPayload, "postgres"),
          event.sourceRunId,
          event.schemaVersion ?? 1
        );

        rowPlaceholders.push(
          `($${base + 1}, $${base + 2}, $${base + 3}, $${base + 4}, $${base + 5}, $${base + 6}, $${base + 7}, $${base + 8}::TIMESTAMPTZ, $${base + 9}::TIMESTAMPTZ, $${base + 10}, $${base + 11}::JSONB, $${base + 12}::JSONB, $${base + 13}, $${base + 14})`
        );
      }

      const sql = `
INSERT INTO gtm.enrichment_events (
  event_id, dedupe_key, entity_type, entity_key, crm_record_id,
  provider, operation, requested_at, completed_at, outcome,
  normalized_payload, raw_payload, source_run_id, schema_version
) VALUES
${rowPlaceholders.join(",\n")}
ON CONFLICT (event_id) DO NOTHING;
`.trim();

      statements.push({ sql, params, rowCount: slice.length });
    }

    return statements;
  }

  // Redshift: size-bounded sequential chunks below 85 KB (Data API max is 100 KB)
  const maxBytes = options.redshiftMaxSqlBytes ?? REDSHIFT_MAX_SQL_BYTES;
  const header = `INSERT INTO gtm.enrichment_events (
  event_id, dedupe_key, entity_type, entity_key, crm_record_id,
  provider, operation, requested_at, completed_at, outcome,
  normalized_payload, raw_payload, source_run_id, schema_version
)
SELECT
  source.event_id, source.dedupe_key, source.entity_type, source.entity_key,
  source.crm_record_id, source.provider, source.operation, source.requested_at,
  source.completed_at, source.outcome, source.normalized_payload, source.raw_payload,
  source.source_run_id, source.schema_version
FROM (\n`;
  const footer = `\n) AS source
WHERE NOT EXISTS (
  SELECT 1 FROM gtm.enrichment_events existing WHERE existing.event_id = source.event_id
);`;
  const overheadBytes = Buffer.byteLength(header + footer, "utf8");
  const separator = "\nUNION ALL\n";
  const sepBytes = Buffer.byteLength(separator, "utf8");

  const statements: BatchSqlStatement[] = [];
  let currentRows: string[] = [];
  let currentBytes = overheadBytes;

  const flush = () => {
    if (currentRows.length === 0) return;
    statements.push({
      sql: `${header}${currentRows.join(separator)}${footer}`,
      rowCount: currentRows.length,
    });
    currentRows = [];
    currentBytes = overheadBytes;
  };

  for (const event of deduped) {
    const rowSql = redshiftSelectRow(event);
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

/**
 * Batch-persists enrichment events to the warehouse ledger.
 * Safely skips writes when `ENVIRONMENT !== "production"`.
 */
export async function recordEnrichmentEventsBatch(
  events: EnrichmentLedgerEvent[],
  client: WarehouseClient = getWarehouseClient()
): Promise<{ written: number; skipped: number; eventIds: string[] }> {
  const eventIds = events.map((e) => enrichmentEventId(e));
  if (events.length === 0) {
    return { written: 0, skipped: 0, eventIds };
  }

  if (process.env.ENVIRONMENT !== "production") {
    console.log(
      `[ledger:skip] ${events.length} enrichment event(s) ENVIRONMENT=${process.env.ENVIRONMENT ?? "unset"}`
    );
    return { written: 0, skipped: events.length, eventIds };
  }

  const batches = buildLedgerBatchUpsert(events, client.dialect);
  let written = 0;
  for (let i = 0; i < batches.length; i++) {
    const batch = batches[i]!;
    await client.execute(batch.sql, {
      name: `record-enrichment-batch-${i + 1}`,
      params: batch.params,
    });
    written += batch.rowCount;
  }

  return { written, skipped: 0, eventIds };
}

/**
 * Persists a single enrichment event to the warehouse ledger.
 * Safely skips writes when `ENVIRONMENT !== "production"`.
 */
export async function recordEnrichmentEvent(
  event: EnrichmentLedgerEvent,
  client: WarehouseClient = getWarehouseClient()
): Promise<LedgerWriteResult> {
  const eventId = enrichmentEventId(event);
  const res = await recordEnrichmentEventsBatch([event], client);
  return {
    eventId,
    status: res.written > 0 ? "written" : "skipped",
  };
}
