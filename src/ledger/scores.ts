import { createHash } from "node:crypto";
import type { AccountScore } from "../domain/scoring";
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
import type { BatchSqlStatement } from "./events";

export interface ScoreSnapshotRecord {
  snapshotId: string;
  score: AccountScore;
  scoredAt: Date | string;
  sourceRunId?: string | null;
}

export interface ScoreBreakdownPayload {
  fit: AccountScore["fit"]["breakdown"];
  engagement: AccountScore["engagement"]["breakdown"];
  fundingCapped: boolean;
}

const POSTGRES_BATCH_SIZE = 100;

export function scoreSnapshotEventId(
  snapshotId: string,
  domain: string
): string {
  return createHash("sha256")
    .update(`score-snapshot:${snapshotId}:${domain.trim().toLowerCase()}`)
    .digest("hex");
}

export function extractScoreBreakdown(score: AccountScore): ScoreBreakdownPayload {
  return {
    fit: score.fit.breakdown,
    engagement: score.engagement.breakdown,
    fundingCapped: score.fit.fundingCapped,
  };
}

function toIsoTimestamp(value: Date | string): string {
  return value instanceof Date ? value.toISOString() : new Date(value).toISOString();
}

function redshiftSelectRow(record: ScoreSnapshotRecord): string {
  const domain = record.score.domain.trim().toLowerCase();
  const eventId = scoreSnapshotEventId(record.snapshotId, domain);
  const scoredAt = sqlTimestamp(record.scoredAt);
  const breakdown = sqlJson(extractScoreBreakdown(record.score), "redshift");

  return `SELECT ${sqlString(eventId)} AS event_id, ${sqlString(record.snapshotId)} AS snapshot_id, ${sqlString(domain)} AS domain, ${record.score.fit.score}::DECIMAL(5,1) AS fit_score, ${sqlString(record.score.fit.grade)} AS fit_grade, ${record.score.engagement.score}::DECIMAL(5,1) AS engagement_score, ${sqlString(record.score.engagement.grade)} AS engagement_grade, ${record.score.finalScore}::DECIMAL(5,1) AS final_score, ${sqlString(record.score.finalGrade)} AS final_grade, ${breakdown} AS score_breakdown, ${scoredAt} AS scored_at, ${sqlNullableString(record.sourceRunId)}::VARCHAR(256) AS source_run_id`;
}

export function buildScoreSnapshotUpsertSql(
  record: ScoreSnapshotRecord,
  dialect: WarehouseDialect
): string {
  const domain = record.score.domain.trim().toLowerCase();
  const eventId = scoreSnapshotEventId(record.snapshotId, domain);
  const scoredAt = sqlTimestamp(record.scoredAt);
  const breakdown = sqlJson(extractScoreBreakdown(record.score), dialect);

  if (dialect === "postgres") {
    return `
INSERT INTO gtm.company_score_snapshots (
  event_id, snapshot_id, domain,
  fit_score, fit_grade,
  engagement_score, engagement_grade,
  final_score, final_grade,
  score_breakdown, scored_at, source_run_id
) VALUES (
  ${sqlString(eventId)},
  ${sqlString(record.snapshotId)},
  ${sqlString(domain)},
  ${record.score.fit.score},
  ${sqlString(record.score.fit.grade)},
  ${record.score.engagement.score},
  ${sqlString(record.score.engagement.grade)},
  ${record.score.finalScore},
  ${sqlString(record.score.finalGrade)},
  ${breakdown},
  ${scoredAt},
  ${sqlNullableString(record.sourceRunId)}
)
ON CONFLICT (event_id) DO NOTHING;
`.trim();
  }

  return `
INSERT INTO gtm.company_score_snapshots (
  event_id, snapshot_id, domain,
  fit_score, fit_grade,
  engagement_score, engagement_grade,
  final_score, final_grade,
  score_breakdown, scored_at, source_run_id
)
SELECT
  source.event_id, source.snapshot_id, source.domain,
  source.fit_score, source.fit_grade,
  source.engagement_score, source.engagement_grade,
  source.final_score, source.final_grade,
  source.score_breakdown, source.scored_at, source.source_run_id
FROM (
  ${redshiftSelectRow(record)}
) AS source
WHERE NOT EXISTS (
  SELECT 1 FROM gtm.company_score_snapshots existing WHERE existing.event_id = source.event_id
);
`.trim();
}

export function buildScoreSnapshotsBatchUpsert(
  records: ScoreSnapshotRecord[],
  dialect: WarehouseDialect,
  options: { postgresBatchSize?: number; redshiftMaxSqlBytes?: number } = {}
): BatchSqlStatement[] {
  if (records.length === 0) return [];

  const uniqueById = new Map<string, ScoreSnapshotRecord>();
  for (const record of records) {
    const id = scoreSnapshotEventId(record.snapshotId, record.score.domain);
    uniqueById.set(id, record);
  }
  const deduped = [...uniqueById.values()];

  if (dialect === "postgres") {
    const chunkSize = Math.max(1, options.postgresBatchSize ?? POSTGRES_BATCH_SIZE);
    const statements: BatchSqlStatement[] = [];

    for (let i = 0; i < deduped.length; i += chunkSize) {
      const slice = deduped.slice(i, i + chunkSize);
      const params: unknown[] = [];
      const rowPlaceholders: string[] = [];

      for (const record of slice) {
        const base = params.length;
        const domain = record.score.domain.trim().toLowerCase();
        const eventId = scoreSnapshotEventId(record.snapshotId, domain);

        params.push(
          eventId,
          record.snapshotId,
          domain,
          record.score.fit.score,
          record.score.fit.grade,
          record.score.engagement.score,
          record.score.engagement.grade,
          record.score.finalScore,
          record.score.finalGrade,
          fitJsonForDialect(extractScoreBreakdown(record.score), "postgres"),
          toIsoTimestamp(record.scoredAt),
          record.sourceRunId ?? null
        );

        rowPlaceholders.push(
          `($${base + 1}, $${base + 2}, $${base + 3}, $${base + 4}, $${base + 5}, $${base + 6}, $${base + 7}, $${base + 8}, $${base + 9}, $${base + 10}::JSONB, $${base + 11}::TIMESTAMPTZ, $${base + 12})`
        );
      }

      const sql = `
INSERT INTO gtm.company_score_snapshots (
  event_id, snapshot_id, domain,
  fit_score, fit_grade,
  engagement_score, engagement_grade,
  final_score, final_grade,
  score_breakdown, scored_at, source_run_id
) VALUES
${rowPlaceholders.join(",\n")}
ON CONFLICT (event_id) DO NOTHING;
`.trim();

      statements.push({ sql, params, rowCount: slice.length });
    }

    return statements;
  }

  const maxBytes = options.redshiftMaxSqlBytes ?? REDSHIFT_MAX_SQL_BYTES;
  const header = `INSERT INTO gtm.company_score_snapshots (
  event_id, snapshot_id, domain,
  fit_score, fit_grade,
  engagement_score, engagement_grade,
  final_score, final_grade,
  score_breakdown, scored_at, source_run_id
)
SELECT
  source.event_id, source.snapshot_id, source.domain,
  source.fit_score, source.fit_grade,
  source.engagement_score, source.engagement_grade,
  source.final_score, source.final_grade,
  source.score_breakdown, source.scored_at, source.source_run_id
FROM (\n`;
  const footer = `\n) AS source
WHERE NOT EXISTS (
  SELECT 1 FROM gtm.company_score_snapshots existing WHERE existing.event_id = source.event_id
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

  for (const record of deduped) {
    const rowSql = redshiftSelectRow(record);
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

export async function recordScoreSnapshotsBatch(
  records: ScoreSnapshotRecord[],
  client: WarehouseClient = getWarehouseClient()
): Promise<{ written: number; skipped: number; eventIds: string[] }> {
  const eventIds = records.map((r) =>
    scoreSnapshotEventId(r.snapshotId, r.score.domain)
  );
  if (records.length === 0) {
    return { written: 0, skipped: 0, eventIds };
  }

  if (process.env.ENVIRONMENT !== "production") {
    return { written: 0, skipped: records.length, eventIds };
  }

  const batches = buildScoreSnapshotsBatchUpsert(records, client.dialect);
  let written = 0;
  for (let i = 0; i < batches.length; i++) {
    const batch = batches[i]!;
    await client.execute(batch.sql, {
      name: `record-score-snapshots-batch-${i + 1}`,
      params: batch.params,
    });
    written += batch.rowCount;
  }

  return { written, skipped: 0, eventIds };
}

export async function recordScoreSnapshot(
  record: ScoreSnapshotRecord,
  client: WarehouseClient = getWarehouseClient()
): Promise<{ eventId: string; status: "written" | "skipped" }> {
  const eventId = scoreSnapshotEventId(record.snapshotId, record.score.domain);
  const res = await recordScoreSnapshotsBatch([record], client);
  return { eventId, status: res.written > 0 ? "written" : "skipped" };
}
