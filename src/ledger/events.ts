import { createHash } from "node:crypto";
import { getWarehouseClient } from "../warehouse";
import {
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

/**
 * Builds an idempotent SQL upsert into `gtm.enrichment_events` for either
 * PostgreSQL (`ON CONFLICT DO NOTHING`) or Amazon Redshift (`MERGE INTO`).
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
MERGE INTO gtm.enrichment_events
USING (
  SELECT
    ${sqlString(eventId)} AS event_id,
    ${sqlString(dedupeKey)} AS dedupe_key,
    ${sqlString(event.entityType)} AS entity_type,
    ${sqlString(entityKey)} AS entity_key,
    ${sqlNullableString(event.crmRecordId)} AS crm_record_id,
    ${sqlString(event.provider)} AS provider,
    ${sqlString(event.operation)} AS operation,
    ${requestedAt} AS requested_at,
    ${completedAt} AS completed_at,
    ${sqlString(event.outcome)} AS outcome,
    ${normalized} AS normalized_payload,
    ${raw} AS raw_payload,
    ${sqlString(event.sourceRunId)} AS source_run_id,
    ${schemaVersion} AS schema_version
) AS source
ON gtm.enrichment_events.event_id = source.event_id
WHEN MATCHED THEN UPDATE SET event_id = source.event_id
WHEN NOT MATCHED THEN INSERT (
  event_id, dedupe_key, entity_type, entity_key, crm_record_id,
  provider, operation, requested_at, completed_at, outcome,
  normalized_payload, raw_payload, source_run_id, schema_version
) VALUES (
  source.event_id, source.dedupe_key, source.entity_type, source.entity_key,
  source.crm_record_id, source.provider, source.operation, source.requested_at,
  source.completed_at, source.outcome, source.normalized_payload, source.raw_payload,
  source.source_run_id, source.schema_version
);
`.trim();
}

/**
 * Persists an enrichment event to the warehouse ledger.
 * Safely skips writes when `ENVIRONMENT !== "production"`.
 */
export async function recordEnrichmentEvent(
  event: EnrichmentLedgerEvent,
  client: WarehouseClient = getWarehouseClient()
): Promise<LedgerWriteResult> {
  const eventId = enrichmentEventId(event);
  if (process.env.ENVIRONMENT !== "production") {
    console.log(
      `[ledger:skip] ${event.entityType} ${event.entityKey} ENVIRONMENT=${process.env.ENVIRONMENT ?? "unset"}`
    );
    return { eventId, status: "skipped" };
  }

  const sql = buildLedgerUpsertSql(event, client.dialect);
  await client.execute(sql, { name: `record-${event.entityType}-enrichment` });
  return { eventId, status: "written" };
}
