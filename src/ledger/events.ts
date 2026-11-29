import { createHash } from "node:crypto";
import { getWarehouseClient } from "../warehouse";
import {
  chunkRedshiftUnionStatements,
  fitJsonForDialect,
  sqlJson,
  sqlString,
  sqlTimestamp,
  toIsoTimestamp,
} from "../warehouse/sql";
import type { WarehouseClient, WarehouseDialect } from "../warehouse/types";

export type EnrichmentEntityType = "company" | "person";
export type EnrichmentOutcome = "completed" | "no_data" | "failed";

export interface EnrichmentLedgerEvent<TNormalized = unknown, TRaw = unknown> {
  entityType: EnrichmentEntityType;
  entityKey: string;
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

  return `SELECT ${sqlString(eventId)} AS event_id, ${sqlString(dedupeKey)} AS dedupe_key, ${sqlString(event.entityType)} AS entity_type, ${sqlString(entityKey)} AS entity_key, ${sqlString(event.provider)} AS provider, ${sqlString(event.operation)} AS operation, ${requestedAt} AS requested_at, ${completedAt} AS completed_at, ${sqlString(event.outcome)} AS outcome, ${normalized} AS normalized_payload, ${raw} AS raw_payload, ${sqlString(event.sourceRunId)} AS source_run_id, ${schemaVersion} AS schema_version`;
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
        params.push(
          enrichmentEventId(event),
          enrichmentDedupeKey(event),
          event.entityType,
          canonicalKey(event.entityType, event.entityKey),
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
          `($${base + 1}, $${base + 2}, $${base + 3}, $${base + 4}, $${base + 5}, $${base + 6}, $${base + 7}::TIMESTAMPTZ, $${base + 8}::TIMESTAMPTZ, $${base + 9}, $${base + 10}::JSONB, $${base + 11}::JSONB, $${base + 12}, $${base + 13})`
        );
      }

      const sql = `
INSERT INTO gtm.enrichment_events (
  event_id, dedupe_key, entity_type, entity_key,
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

  return chunkRedshiftUnionStatements({
    header: `INSERT INTO gtm.enrichment_events (
  event_id, dedupe_key, entity_type, entity_key,
  provider, operation, requested_at, completed_at, outcome,
  normalized_payload, raw_payload, source_run_id, schema_version
)
SELECT
  source.event_id, source.dedupe_key, source.entity_type, source.entity_key,
  source.provider, source.operation, source.requested_at, source.completed_at,
  source.outcome, source.normalized_payload, source.raw_payload,
  source.source_run_id, source.schema_version
FROM (\n`,
    footer: `\n) AS source
WHERE NOT EXISTS (
  SELECT 1 FROM gtm.enrichment_events existing WHERE existing.event_id = source.event_id
);`,
    rows: deduped.map(redshiftSelectRow),
    maxBytes: options.redshiftMaxSqlBytes,
  });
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
