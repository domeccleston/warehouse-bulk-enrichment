import { buildScoringCohortSql, ENRICHMENT_DEFAULTS } from "../config/cohorts";
import {
  hasScoreChanged,
  parseFundingUsd,
  scoreAccountPriority,
  type AccountScore,
  type StoredScoreSummary,
} from "../domain/scoring";
import { AsyncWriterPool } from "../integrations/attio/pool";
import { writeScoreToAttio } from "../integrations/attio/writers";
import { postToSlack } from "../integrations/slack";
import { recordScoreSnapshot } from "../ledger/scores";
import { getWarehouseClient } from "../warehouse";

export interface ScoreCompaniesPayload {
  limit?: number;
  forceAll?: boolean;
  sourceRunId?: string;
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

export async function runScoreCompanies(payload?: ScoreCompaniesPayload) {
  const startedAt = Date.now();
  const warehouse = getWarehouseClient();
  const snapshotId = new Date().toISOString().slice(0, 10);

  const rows = await warehouse.query<ScoringCohortRow>(
    buildScoringCohortSql({ dialect: warehouse.dialect, limit: payload?.limit }),
    { name: "score-companies-cohort" }
  );

  if (rows.length === 0) {
    await postToSlack("ℹ️ *Account scoring* — no enriched companies to score.");
    return { scored: 0, changed: 0, unchanged: 0, fundingCapped: 0 };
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

  // Delta-only writes: persist snapshot to warehouse ledger FIRST, then project to CRM.
  const ledgerStats = { written: 0, skipped: 0 };
  const pool = new AsyncWriterPool<AccountScore>(
    ENRICHMENT_DEFAULTS.crmConcurrency,
    async (score) => {
      const persisted = await recordScoreSnapshot(
        {
          snapshotId,
          score,
          scoredAt: new Date(),
          sourceRunId: payload?.sourceRunId ?? null,
        },
        warehouse
      );
      ledgerStats[persisted.status]++;
      return writeScoreToAttio(score);
    },
    (s) => s.domain
  );

  pool.enqueue(changedScores);
  pool.close();
  await pool.drain();

  const wallSeconds = Math.max(1, Math.round((Date.now() - startedAt) / 1_000));
  const unchanged = rows.length - changedScores.length;

  await postToSlack(
    [
      `🎯 *Account scoring complete* (${snapshotId})`,
      `Scored ${rows.length} accounts in ${wallSeconds}s — ${changedScores.length} changed, ${unchanged} unchanged (delta-skipped)`,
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
    ledgerStats,
    crm: { ok: pool.ok, skipped: pool.skipped, failed: pool.failed },
  };
}
