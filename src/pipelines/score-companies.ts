import { buildScoringCohortSql, ENRICHMENT_DEFAULTS } from "../config/cohorts";
import {
  hasScoreChanged,
  parseFundingUsd,
  scoreAccountPriority,
  type AccountScore,
  type StoredScoreSummary,
} from "../domain/scoring";
import { AsyncWriterPool } from "../integrations/attio/pool";
import {
  writeScoreToAttio,
  type AttioWriteOutcome,
} from "../integrations/attio/writers";
import { postToSlack } from "../integrations/slack";
import {
  fetchUnsyncedScores,
  recordCrmSyncResultsBatch,
  type CrmSyncRecord,
  type UnsyncedScoreRow,
} from "../ledger/crm-sync";
import {
  recordScoreSnapshotsBatch,
  type ScoreSnapshotRecord,
} from "../ledger/scores";
import { getWarehouseClient } from "../warehouse";
import type { WarehouseClient } from "../warehouse/types";

export interface ScoreCompaniesPayload {
  limit?: number;
  forceAll?: boolean;
  dryRun?: boolean;
  sourceRunId?: string;
}

export interface ScoreCompaniesDeps {
  warehouse?: WarehouseClient;
  writeScore?: (score: AccountScore) => Promise<AttioWriteOutcome>;
  postSlack?: (text: string) => Promise<void>;
}

interface ScoringCohortRow extends StoredScoreSummary {
  domain: string;
  category: string | null;
  headcount: number | null;
  total_funding: string | number | null;
  mau_30d: number;
  mau_previous_month: number;
  senior_mau_30d: number;
  power_senior_mau_30d: number;
}

export async function runScoreCompanies(
  payload?: ScoreCompaniesPayload,
  deps: ScoreCompaniesDeps = {}
) {
  const startedAt = Date.now();
  const isProd = process.env.ENVIRONMENT === "production";
  const isDryRun = Boolean(payload?.dryRun);
  const warehouse = deps.warehouse ?? getWarehouseClient();
  const writeScore = deps.writeScore ?? writeScoreToAttio;
  const notifySlack = deps.postSlack ?? postToSlack;
  const snapshotId = new Date().toISOString().slice(0, 10);

  const rows = await warehouse.query<ScoringCohortRow>(
    buildScoringCohortSql({ dialect: warehouse.dialect, limit: payload?.limit }),
    { name: "score-companies-cohort" }
  );

  if (rows.length === 0) {
    await notifySlack("ℹ️ *Account scoring* — no enriched companies to score.");
    return {
      scored: 0,
      changed: 0,
      unchanged: 0,
      fundingCapped: 0,
      gradeCounts: { "A+": 0, A: 0, B: 0, C: 0 },
      ledgerStats: { written: 0, skipped: 0 },
      crm: { ok: 0, skipped: 0, failed: 0, replayedFromLedger: 0 },
    };
  }

  let fundingCapped = 0;
  const changedScores: AccountScore[] = [];
  const gradeCounts: Record<string, number> = { "A+": 0, A: 0, B: 0, C: 0 };

  for (const row of rows) {
    const score = scoreAccountPriority(
      row.domain,
      {
        category: row.category,
        headcount: row.headcount !== null ? Number(row.headcount) : null,
        fundingUsd: parseFundingUsd(row.total_funding),
      },
      {
        mau30d: Number(row.mau_30d ?? 0),
        mauPreviousMonth: Number(row.mau_previous_month ?? 0),
        seniorMau30d: Number(row.senior_mau_30d ?? 0),
        powerSeniorMau30d: Number(row.power_senior_mau_30d ?? 0),
      }
    );

    if (score.fit.fundingCapped) fundingCapped++;
    gradeCounts[score.finalGrade] = (gradeCounts[score.finalGrade] ?? 0) + 1;

    if (payload?.forceAll || hasScoreChanged(score, row)) {
      changedScores.push(score);
    }
  }

  const unchanged = rows.length - changedScores.length;

  if (isDryRun) {
    console.log(
      `[dry-run] Account scoring (${snapshotId}): ${rows.length} scored, ${changedScores.length} changed, ${unchanged} unchanged`
    );
    return {
      dryRun: true,
      scored: rows.length,
      changed: changedScores.length,
      unchanged,
      fundingCapped,
      gradeCounts,
    };
  }

  // ── Phase A: Batch-write changed score snapshots to warehouse ledger ──────────
  const scoredAt = new Date();
  const snapshotRecords: ScoreSnapshotRecord[] = changedScores.map((score) => ({
    snapshotId,
    score,
    scoredAt,
    sourceRunId: payload?.sourceRunId ?? null,
  }));

  const ledgerStats = await recordScoreSnapshotsBatch(snapshotRecords, warehouse);

  // ── Phase B: Decoupled CRM projection pass from `gtm.company_scores_current` ──
  // Replays any latest score snapshot whose Attio write previously failed, even
  // if `changedScores.length === 0` on today's run.
  const unsyncedScores: UnsyncedScoreRow[] = isProd
    ? await fetchUnsyncedScores(warehouse, { limit: payload?.limit ?? 5_000 })
    : changedScores.map((score, idx) => ({
        eventId: ledgerStats.eventIds[idx] ?? `dev_${score.domain}`,
        snapshotId,
        score,
      }));

  const syncRecords: CrmSyncRecord[] = [];
  const pool = new AsyncWriterPool<UnsyncedScoreRow>(
    ENRICHMENT_DEFAULTS.crmConcurrency,
    async (row) => {
      try {
        const res = await writeScore(row.score);
        if (res.status === "written") {
          syncRecords.push({
            entityType: "score",
            entityKey: row.score.domain,
            targetCrm: "attio",
            sourceEventId: row.eventId,
            status: "synced",
            crmRecordId: res.recordId,
            lastError: null,
            syncedAt: new Date(),
          });
        }
        return res.status;
      } catch (err) {
        syncRecords.push({
          entityType: "score",
          entityKey: row.score.domain,
          targetCrm: "attio",
          sourceEventId: row.eventId,
          status: "failed",
          lastError: (err as Error).message,
          syncedAt: null,
        });
        throw err;
      }
    },
    (row) => row.score.domain,
    1
  );

  pool.enqueue(unsyncedScores);
  pool.close();
  await pool.drain();

  if (syncRecords.length > 0) {
    await recordCrmSyncResultsBatch(syncRecords, warehouse);
  }

  const wallSeconds = Math.max(1, Math.round((Date.now() - startedAt) / 1_000));
  const replayedFromLedger = Math.max(0, unsyncedScores.length - changedScores.length);

  await notifySlack(
    [
      `🎯 *Account scoring complete* (${snapshotId})`,
      `Scored ${rows.length} accounts in ${wallSeconds}s — ${changedScores.length} changed, ${unchanged} unchanged (delta-skipped)` +
        (replayedFromLedger > 0 ? ` | 🔁 ${replayedFromLedger} CRM replay(s)` : ""),
      `Grades: A+ ${gradeCounts["A+"]} | A ${gradeCounts["A"]} | B ${gradeCounts["B"]} | C ${gradeCounts["C"]}` +
        (fundingCapped > 0 ? ` | 🛡 ${fundingCapped} hallucinated funding cap(s)` : ""),
      `CRM: ${pool.ok} ok, ${pool.skipped} skipped, ${pool.failed} failed | Ledger: ${ledgerStats.written} written, ${ledgerStats.skipped} dev-skipped`,
    ].join("\n")
  );

  return {
    scored: rows.length,
    changed: changedScores.length,
    unchanged,
    fundingCapped,
    gradeCounts,
    ledgerStats: { written: ledgerStats.written, skipped: ledgerStats.skipped },
    crm: {
      ok: pool.ok,
      skipped: pool.skipped,
      failed: pool.failed,
      replayedFromLedger,
    },
  };
}
