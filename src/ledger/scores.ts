import { createHash } from "node:crypto";
import type { AccountScore } from "../domain/scoring";
import { getWarehouseClient } from "../warehouse";
import { sqlNullableString, sqlString, sqlTimestamp } from "../warehouse/sql";
import type { WarehouseClient, WarehouseDialect } from "../warehouse/types";

export interface ScoreSnapshotRecord {
  snapshotId: string;
  score: AccountScore;
  scoredAt: Date | string;
  sourceRunId?: string | null;
}

export function scoreSnapshotEventId(
  snapshotId: string,
  domain: string
): string {
  return createHash("sha256")
    .update(`score-snapshot:${snapshotId}:${domain.trim().toLowerCase()}`)
    .digest("hex");
}

export function buildScoreSnapshotUpsertSql(
  record: ScoreSnapshotRecord,
  dialect: WarehouseDialect
): string {
  const domain = record.score.domain.trim().toLowerCase();
  const eventId = scoreSnapshotEventId(record.snapshotId, domain);
  const scoredAt = sqlTimestamp(record.scoredAt);

  if (dialect === "postgres") {
    return `
INSERT INTO gtm.company_score_snapshots (
  event_id, snapshot_id, domain,
  fit_score, fit_grade,
  engagement_score, engagement_grade,
  final_score, final_grade,
  scored_at, source_run_id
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
  ${scoredAt},
  ${sqlNullableString(record.sourceRunId)}
)
ON CONFLICT (event_id) DO NOTHING;
`.trim();
  }

  return `
MERGE INTO gtm.company_score_snapshots
USING (
  SELECT
    ${sqlString(eventId)} AS event_id,
    ${sqlString(record.snapshotId)} AS snapshot_id,
    ${sqlString(domain)} AS domain,
    ${record.score.fit.score}::DECIMAL(5,1) AS fit_score,
    ${sqlString(record.score.fit.grade)} AS fit_grade,
    ${record.score.engagement.score}::DECIMAL(5,1) AS engagement_score,
    ${sqlString(record.score.engagement.grade)} AS engagement_grade,
    ${record.score.finalScore}::DECIMAL(5,1) AS final_score,
    ${sqlString(record.score.finalGrade)} AS final_grade,
    ${scoredAt} AS scored_at,
    ${sqlNullableString(record.sourceRunId)} AS source_run_id
) AS source
ON gtm.company_score_snapshots.event_id = source.event_id
WHEN MATCHED THEN UPDATE SET event_id = source.event_id
WHEN NOT MATCHED THEN INSERT (
  event_id, snapshot_id, domain,
  fit_score, fit_grade,
  engagement_score, engagement_grade,
  final_score, final_grade,
  scored_at, source_run_id
) VALUES (
  source.event_id, source.snapshot_id, source.domain,
  source.fit_score, source.fit_grade,
  source.engagement_score, source.engagement_grade,
  source.final_score, source.final_grade,
  source.scored_at, source.source_run_id
);
`.trim();
}

export async function recordScoreSnapshot(
  record: ScoreSnapshotRecord,
  client: WarehouseClient = getWarehouseClient()
): Promise<{ eventId: string; status: "written" | "skipped" }> {
  const eventId = scoreSnapshotEventId(record.snapshotId, record.score.domain);
  if (process.env.ENVIRONMENT !== "production") {
    return { eventId, status: "skipped" };
  }

  const sql = buildScoreSnapshotUpsertSql(record, client.dialect);
  await client.execute(sql, { name: "record-company-score-snapshot" });
  return { eventId, status: "written" };
}
