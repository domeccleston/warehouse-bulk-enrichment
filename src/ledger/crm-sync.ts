import { createHash } from "node:crypto";
import type { AccountScore, ScoreGrade } from "../domain/scoring";
import type { EnrichedCompany } from "../integrations/parallel/company";
import type { EnrichedPerson } from "../integrations/parallel/people";
import { getWarehouseClient } from "../warehouse";
import {
  REDSHIFT_MAX_SQL_BYTES,
  sqlNullableString,
  sqlString,
  sqlTimestamp,
} from "../warehouse/sql";
import type { WarehouseClient, WarehouseDialect } from "../warehouse/types";
import type { BatchSqlStatement } from "./events";

export type CrmSyncEntityType = "company" | "person" | "score";
export type CrmSyncStatus = "synced" | "failed";

export interface CrmSyncRecord {
  entityType: CrmSyncEntityType;
  entityKey: string;
  targetCrm: string;
  sourceEventId: string;
  status: CrmSyncStatus;
  crmRecordId?: string | null;
  lastError?: string | null;
  syncedAt?: Date | string | null;
}

export interface UnsyncedCompanyRow {
  eventId: string;
  company: EnrichedCompany;
}

export interface UnsyncedPersonRow {
  eventId: string;
  email: string;
  person: EnrichedPerson;
}

export interface UnsyncedScoreRow {
  eventId: string;
  snapshotId: string;
  score: AccountScore;
}

const POSTGRES_BATCH_SIZE = 100;
const MAX_ERROR_LENGTH = 1_900;

export function crmSyncKey(
  targetCrm: string,
  entityType: CrmSyncEntityType,
  entityKey: string,
  sourceEventId: string
): string {
  return createHash("sha256")
    .update(
      [
        targetCrm.trim().toLowerCase(),
        entityType,
        entityKey.trim().toLowerCase(),
        sourceEventId.trim(),
      ].join(":")
    )
    .digest("hex");
}

function toIsoOrNull(value?: Date | string | null): string | null {
  if (!value) return null;
  return value instanceof Date ? value.toISOString() : new Date(value).toISOString();
}

function redshiftSelectRow(rec: CrmSyncRecord): string {
  const key = rec.entityKey.trim().toLowerCase();
  const target = rec.targetCrm.trim().toLowerCase();
  const syncKey = crmSyncKey(target, rec.entityType, key, rec.sourceEventId);
  const syncedAt = rec.syncedAt ? sqlTimestamp(rec.syncedAt) : "NULL::TIMESTAMPTZ";

  return `SELECT ${sqlString(syncKey)} AS sync_key, ${sqlString(rec.entityType)} AS entity_type, ${sqlString(key)} AS entity_key, ${sqlString(target)} AS target_crm, ${sqlString(rec.sourceEventId)} AS source_event_id, ${sqlString(rec.status)} AS status, ${sqlNullableString(rec.crmRecordId, 128)}::VARCHAR(128) AS crm_record_id, ${sqlNullableString(rec.lastError, MAX_ERROR_LENGTH)}::VARCHAR(2000) AS last_error, ${syncedAt} AS synced_at`;
}

/**
 * Builds chunked batch upserts for `gtm.crm_sync_state`.
 */
export function buildCrmSyncBatchUpsert(
  records: CrmSyncRecord[],
  dialect: WarehouseDialect,
  options: { postgresBatchSize?: number; redshiftMaxSqlBytes?: number } = {}
): BatchSqlStatement[] {
  if (records.length === 0) return [];

  const unique = new Map<string, CrmSyncRecord>();
  for (const rec of records) {
    const k = crmSyncKey(rec.targetCrm, rec.entityType, rec.entityKey, rec.sourceEventId);
    unique.set(k, rec);
  }
  const deduped = [...unique.values()];

  if (dialect === "postgres") {
    const chunkSize = Math.max(1, options.postgresBatchSize ?? POSTGRES_BATCH_SIZE);
    const statements: BatchSqlStatement[] = [];

    for (let i = 0; i < deduped.length; i += chunkSize) {
      const slice = deduped.slice(i, i + chunkSize);
      const params: unknown[] = [];
      const rowPlaceholders: string[] = [];

      for (const rec of slice) {
        const base = params.length;
        const entityKey = rec.entityKey.trim().toLowerCase();
        const target = rec.targetCrm.trim().toLowerCase();
        const syncKey = crmSyncKey(target, rec.entityType, entityKey, rec.sourceEventId);

        params.push(
          syncKey,
          rec.entityType,
          entityKey,
          target,
          rec.sourceEventId,
          rec.status,
          rec.crmRecordId ?? null,
          rec.lastError ? rec.lastError.slice(0, MAX_ERROR_LENGTH) : null,
          toIsoOrNull(rec.syncedAt)
        );

        rowPlaceholders.push(
          `($${base + 1}, $${base + 2}, $${base + 3}, $${base + 4}, $${base + 5}, $${base + 6}, $${base + 7}, 1, $${base + 8}, $${base + 9}::TIMESTAMPTZ, NOW())`
        );
      }

      const sql = `
INSERT INTO gtm.crm_sync_state (
  sync_key, entity_type, entity_key, target_crm, source_event_id,
  status, crm_record_id, attempts, last_error, synced_at, updated_at
) VALUES
${rowPlaceholders.join(",\n")}
ON CONFLICT (sync_key) DO UPDATE SET
  status = EXCLUDED.status,
  crm_record_id = COALESCE(EXCLUDED.crm_record_id, gtm.crm_sync_state.crm_record_id),
  attempts = gtm.crm_sync_state.attempts + 1,
  last_error = EXCLUDED.last_error,
  synced_at = COALESCE(EXCLUDED.synced_at, gtm.crm_sync_state.synced_at),
  updated_at = NOW();
`.trim();

      statements.push({ sql, params, rowCount: slice.length });
    }

    return statements;
  }

  // Redshift: chunked sequential MERGE statements sized below 85 KB
  const maxBytes = options.redshiftMaxSqlBytes ?? REDSHIFT_MAX_SQL_BYTES;
  const header = `MERGE INTO gtm.crm_sync_state\nUSING (\n`;
  const footer = `\n) AS source
ON gtm.crm_sync_state.sync_key = source.sync_key
WHEN MATCHED THEN UPDATE SET
  status = source.status,
  crm_record_id = COALESCE(source.crm_record_id, gtm.crm_sync_state.crm_record_id),
  attempts = gtm.crm_sync_state.attempts + 1,
  last_error = source.last_error,
  synced_at = COALESCE(source.synced_at, gtm.crm_sync_state.synced_at),
  updated_at = GETDATE()
WHEN NOT MATCHED THEN INSERT (
  sync_key, entity_type, entity_key, target_crm, source_event_id,
  status, crm_record_id, attempts, last_error, synced_at, updated_at
) VALUES (
  source.sync_key, source.entity_type, source.entity_key, source.target_crm,
  source.source_event_id, source.status, source.crm_record_id, 1,
  source.last_error, source.synced_at, GETDATE()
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

  for (const rec of deduped) {
    const rowSql = redshiftSelectRow(rec);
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

export async function recordCrmSyncResultsBatch(
  records: CrmSyncRecord[],
  client: WarehouseClient = getWarehouseClient()
): Promise<{ written: number; skipped: number }> {
  if (records.length === 0) return { written: 0, skipped: 0 };
  if (process.env.ENVIRONMENT !== "production") {
    return { written: 0, skipped: records.length };
  }

  const batches = buildCrmSyncBatchUpsert(records, client.dialect);
  let written = 0;
  for (let i = 0; i < batches.length; i++) {
    const batch = batches[i]!;
    await client.execute(batch.sql, {
      name: `record-crm-sync-batch-${i + 1}`,
      params: batch.params,
    });
    written += batch.rowCount;
  }
  return { written, skipped: 0 };
}

/**
 * Fetches companies from `gtm.company_enrichment_current` whose latest ledger
 * `event_id` does not yet have a `synced` row in `gtm.crm_sync_state`.
 */
export async function fetchUnsyncedCompanies(
  client: WarehouseClient = getWarehouseClient(),
  options: { targetCrm?: string; limit?: number } = {}
): Promise<UnsyncedCompanyRow[]> {
  const target = (options.targetCrm ?? "attio").trim().toLowerCase();
  const limit = Math.min(5_000, Math.max(1, Math.trunc(options.limit ?? 1_000)));

  const rows = await client.query<{
    event_id: string;
    domain: string;
    canonical_domain: string | null;
    name: string | null;
    headcount: number | string | null;
    employee_range: string | null;
    industry: string | null;
    description: string | null;
    linkedin_url: string | null;
    founded: number | string | null;
    funding_stage: string | null;
    total_funding: string | null;
    country: string | null;
    city: string | null;
    category: string | null;
  }>(
    `
SELECT
  ce.event_id,
  ce.domain,
  ce.canonical_domain,
  ce.name,
  ce.headcount,
  ce.employee_range,
  ce.industry,
  ce.description,
  ce.linkedin_url,
  ce.founded,
  ce.funding_stage,
  ce.total_funding,
  ce.country,
  ce.city,
  ce.category
FROM gtm.company_enrichment_current ce
LEFT JOIN gtm.crm_sync_state cs
  ON cs.target_crm = ${sqlString(target)}
 AND cs.entity_type = 'company'
 AND cs.entity_key = ce.domain
 AND cs.source_event_id = ce.event_id
WHERE cs.status IS NULL OR cs.status != 'synced'
ORDER BY ce.enriched_at DESC, ce.domain ASC
LIMIT ${limit};
`.trim(),
    { name: "fetch-unsynced-companies" }
  );

  return rows.map((r) => ({
    eventId: r.event_id,
    company: {
      domain: r.domain.trim().toLowerCase(),
      canonical_domain: (r.canonical_domain || r.domain).trim().toLowerCase(),
      name: r.name,
      employee_count: r.headcount !== null ? Number(r.headcount) : null,
      employee_range: r.employee_range,
      industry: r.industry,
      description: r.description,
      linkedin_url: r.linkedin_url,
      founded: r.founded !== null ? Number(r.founded) : null,
      funding_stage: r.funding_stage,
      total_funding: r.total_funding,
      country: r.country,
      city: r.city,
      category: r.category ?? "Other",
    },
  }));
}

/**
 * Fetches people from `gtm.person_enrichment_current` whose latest ledger
 * `event_id` does not yet have a `synced` row in `gtm.crm_sync_state`.
 */
export async function fetchUnsyncedPeople(
  client: WarehouseClient = getWarehouseClient(),
  options: { targetCrm?: string; limit?: number } = {}
): Promise<UnsyncedPersonRow[]> {
  const target = (options.targetCrm ?? "attio").trim().toLowerCase();
  const limit = Math.min(5_000, Math.max(1, Math.trunc(options.limit ?? 1_000)));

  const rows = await client.query<{
    event_id: string;
    email: string;
    job_title: string | null;
    department: string | null;
    seniority: string | null;
    linkedin_url: string | null;
    city: string | null;
    country: string | null;
    tenure_months: number | string | null;
    employment_type: string | null;
  }>(
    `
SELECT
  pe.event_id,
  pe.email,
  pe.job_title,
  pe.department,
  pe.seniority,
  pe.linkedin_url,
  pe.city,
  pe.country,
  pe.tenure_months,
  pe.employment_type
FROM gtm.person_enrichment_current pe
LEFT JOIN gtm.crm_sync_state cs
  ON cs.target_crm = ${sqlString(target)}
 AND cs.entity_type = 'person'
 AND cs.entity_key = pe.email
 AND cs.source_event_id = pe.event_id
WHERE cs.status IS NULL OR cs.status != 'synced'
ORDER BY pe.enriched_at DESC, pe.email ASC
LIMIT ${limit};
`.trim(),
    { name: "fetch-unsynced-people" }
  );

  return rows.map((r) => ({
    eventId: r.event_id,
    email: r.email.trim().toLowerCase(),
    person: {
      job_title: r.job_title ?? "",
      department: r.department ?? "Unknown",
      seniority: r.seniority ?? "Unknown",
      linkedin_url: r.linkedin_url ?? "",
      city: r.city ?? "",
      country: r.country ?? "",
      tenure_months: r.tenure_months !== null ? Number(r.tenure_months) : 0,
      employment_type:
        (r.employment_type as EnrichedPerson["employment_type"]) ?? "Unknown",
    },
  }));
}

/**
 * Fetches latest account scores from `gtm.company_scores_current` whose latest
 * `event_id` does not yet have a `synced` row in `gtm.crm_sync_state`.
 */
export async function fetchUnsyncedScores(
  client: WarehouseClient = getWarehouseClient(),
  options: { targetCrm?: string; limit?: number } = {}
): Promise<UnsyncedScoreRow[]> {
  const target = (options.targetCrm ?? "attio").trim().toLowerCase();
  const limit = Math.min(5_000, Math.max(1, Math.trunc(options.limit ?? 5_000)));

  const rows = await client.query<{
    event_id: string;
    snapshot_id: string;
    domain: string;
    fit_score: number | string;
    fit_grade: ScoreGrade;
    engagement_score: number | string;
    engagement_grade: ScoreGrade;
    final_score: number | string;
    final_grade: ScoreGrade;
    score_breakdown: unknown;
  }>(
    `
SELECT
  sc.event_id,
  sc.snapshot_id,
  sc.domain,
  sc.fit_score,
  sc.fit_grade,
  sc.engagement_score,
  sc.engagement_grade,
  sc.final_score,
  sc.final_grade,
  sc.score_breakdown
FROM gtm.company_scores_current sc
LEFT JOIN gtm.crm_sync_state cs
  ON cs.target_crm = ${sqlString(target)}
 AND cs.entity_type = 'score'
 AND cs.entity_key = sc.domain
 AND cs.source_event_id = sc.event_id
WHERE cs.status IS NULL OR cs.status != 'synced'
ORDER BY sc.scored_at DESC, sc.domain ASC
LIMIT ${limit};
`.trim(),
    { name: "fetch-unsynced-scores" }
  );

  return rows.map((r) => {
    const parsedBreakdown =
      typeof r.score_breakdown === "string"
        ? (JSON.parse(r.score_breakdown) as Record<string, unknown>)
        : ((r.score_breakdown ?? {}) as Record<string, unknown>);
    const fitBreakdown = (parsedBreakdown.fit ?? {
      categoryPts: 0,
      headcountPts: 0,
      fundingPts: 0,
    }) as AccountScore["fit"]["breakdown"];
    const engBreakdown = (parsedBreakdown.engagement ?? {
      mauPts: 0,
      seniorMauPts: 0,
      powerSeniorMauPts: 0,
      growthPts: 0,
    }) as AccountScore["engagement"]["breakdown"];

    return {
      eventId: r.event_id,
      snapshotId: r.snapshot_id,
      score: {
        domain: r.domain.trim().toLowerCase(),
        fit: {
          score: Number(r.fit_score),
          grade: r.fit_grade,
          fundingCapped: Boolean(parsedBreakdown.fundingCapped),
          breakdown: fitBreakdown,
        },
        engagement: {
          score: Number(r.engagement_score),
          grade: r.engagement_grade,
          breakdown: engBreakdown,
        },
        finalScore: Number(r.final_score),
        finalGrade: r.final_grade,
      },
    };
  });
}
