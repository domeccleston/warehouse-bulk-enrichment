import { buildCompanyCohortSql, ENRICHMENT_DEFAULTS } from "../config/cohorts";
import { calculateRunCost, formatEnrichmentSlackSummary } from "../domain/cost";
import { AsyncWriterPool } from "../integrations/attio/pool";
import {
  writeCompanyToAttio,
  type AttioWriteOutcome,
} from "../integrations/attio/writers";
import {
  checkRunSpendBudget,
  chunkArray,
  executeParallelGroup,
  type ParallelTaskEvent,
} from "../integrations/parallel/client";
import {
  COMPANY_INPUT_SCHEMA,
  COMPANY_OUTPUT_SCHEMA,
  mockParallelCompanyOutput,
  toEnrichedCompany,
  type CompanyInput,
  type EnrichedCompany,
  type ParallelCompanyOutput,
} from "../integrations/parallel/company";
import { postToSlack } from "../integrations/slack";
import {
  fetchUnsyncedCompanies,
  recordCrmSyncResultsBatch,
  type CrmSyncRecord,
  type UnsyncedCompanyRow,
} from "../ledger/crm-sync";
import {
  recordEnrichmentEventsBatch,
  type EnrichmentLedgerEvent,
} from "../ledger/events";
import { getWarehouseClient } from "../warehouse";
import type { WarehouseClient } from "../warehouse/types";

export interface CompanyEnrichmentPayload {
  /** Max domains to pull from the warehouse cohort queue. Ignored when `domains` is set. */
  fetchLimit?: number;
  /** Explicit override mode: bypasses the warehouse queue & 365-day recency filter. */
  domains?: string[];
  /** Use deterministic local mock enrichments instead of calling Parallel AI. */
  mock?: boolean;
  /** Inspect cohort & estimated cost without calling Parallel or writing anywhere. */
  dryRun?: boolean;
  /** Resume polling/streaming an already-created Parallel Task Group without re-paying. */
  taskgroupId?: string;
  /** Optional override for `MAX_RUN_SPEND_USD` pre-flight cap. */
  maxSpendUsd?: number | null;
}

export interface CompanyEnrichmentDeps {
  warehouse?: WarehouseClient;
  writeCompany?: (company: EnrichedCompany) => Promise<AttioWriteOutcome>;
  postSlack?: (text: string) => Promise<void>;
}

const DOMAIN_REGEX =
  /^(?=.{1,253}$)(?:[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?\.)+[a-z]{2,63}$/;

export async function runCompanyEnrichment(
  payload?: CompanyEnrichmentPayload,
  deps: CompanyEnrichmentDeps = {}
) {
  const startedAt = Date.now();
  const isDev = process.env.IS_DEV === "true";
  const isProd = process.env.ENVIRONMENT === "production";
  const defaultLimit = isDev ? 20 : 1_000;
  const processor = process.env.DEFAULT_PARALLEL_PROCESSOR ?? "base";
  const isMock = Boolean(payload?.mock);
  const isDryRun = Boolean(payload?.dryRun);
  const isResumed = Boolean(payload?.taskgroupId);
  const isExplicit = (payload?.domains?.length ?? 0) > 0;
  const writeCompany = deps.writeCompany ?? writeCompanyToAttio;
  const notifySlack = deps.postSlack ?? postToSlack;

  // Defer warehouse initialization when running explicit --domains in dev/dry-run/mock mode
  const needsWarehouse = !isExplicit || isProd || Boolean(deps.warehouse);
  const warehouse = needsWarehouse
    ? (deps.warehouse ?? getWarehouseClient())
    : null;

  const domains = isResumed
    ? []
    : isExplicit
      ? [
          ...new Set(
            payload!.domains!
              .map((d) => d.trim().toLowerCase())
              .filter((d) => DOMAIN_REGEX.test(d))
          ),
        ]
      : (
          await warehouse!.query<{ domain: string }>(
            buildCompanyCohortSql({
              fetchLimit: payload?.fetchLimit ?? defaultLimit,
              force: false,
              dialect: warehouse!.dialect,
            }),
            { name: "company-enrichment-cohort" }
          )
        ).map((r) => r.domain.trim().toLowerCase());

  if (isDryRun) {
    const cost = calculateRunCost({
      submitted: domains.length,
      processor,
      wallSeconds: 1,
    });
    console.log(
      `[dry-run] Company enrichment: ${domains.length} domain(s) queued | est. Parallel ${cost.parallelLabel}`
    );
    if (domains.length > 0) {
      console.log(`[dry-run] Sample domains: ${domains.slice(0, 10).join(", ")}`);
    }
    return {
      dryRun: true,
      queued: domains.length,
      domains,
      estimatedParallelCostUsd: cost.parallelCostUsd,
    };
  }

  let submitted = 0;
  let completed = 0;
  let failed = 0;
  const taskgroupIds: string[] = [];
  const ledgerEvents: EnrichmentLedgerEvent[] = [];
  const devProjectionCandidates: EnrichedCompany[] = [];

  // ── Phase A: Enrich via Parallel (or mock) and batch-write to warehouse ledger ──
  if (isResumed || domains.length > 0) {
    type Event = ParallelTaskEvent<CompanyInput, ParallelCompanyOutput>;

    if (isMock && !isResumed) {
      const mockRunPrefix = `mock_co_${Date.now()}`;
      submitted = domains.length;
      completed = domains.length;
      for (const domain of domains) {
        const raw = mockParallelCompanyOutput(domain);
        const company = toEnrichedCompany(domain, raw);
        devProjectionCandidates.push(company);
        ledgerEvents.push({
          entityType: "company",
          entityKey: domain,
          provider: "parallel",
          operation: "company_profile",
          completedAt: new Date(),
          outcome: "completed",
          normalizedPayload: company,
          rawPayload: raw,
          sourceRunId: `${mockRunPrefix}_${domain}`,
        });
      }
    } else {
      if (!isResumed) {
        checkRunSpendBudget({
          itemCount: domains.length,
          processor,
          maxSpendUsd: payload?.maxSpendUsd,
        });
      }

      const chunks = isResumed
        ? [[]]
        : chunkArray(
            domains.map((domain) => ({ domain })),
            ENRICHMENT_DEFAULTS.parallelGroups
          );

      const groupResults = await Promise.all(
        chunks.map((inputs, idx) =>
          executeParallelGroup<CompanyInput, ParallelCompanyOutput>({
            groupIndex: idx,
            inputs,
            inputSchema: COMPANY_INPUT_SCHEMA,
            outputSchema: COMPANY_OUTPUT_SCHEMA,
            processor,
            existingTaskgroupId: isResumed ? payload!.taskgroupId : undefined,
          })
        )
      );

      for (const group of groupResults) {
        taskgroupIds.push(group.taskgroupId);
        submitted += group.submitted;
        completed += group.completed.length;
        failed += group.failed.length;

        for (const evt of group.completed as Event[]) {
          const domain = evt.input.input.domain;
          const raw = evt.output!.content;
          const company = toEnrichedCompany(domain, raw);
          devProjectionCandidates.push(company);
          ledgerEvents.push({
            entityType: "company",
            entityKey: domain,
            provider: "parallel",
            operation: "company_profile",
            completedAt: new Date(),
            outcome: "completed",
            normalizedPayload: company,
            rawPayload: raw,
            sourceRunId: evt.run.run_id,
          });
        }

        // Persist failed outcomes so dead/parked domains observe the 14-day cooldown
        for (const failure of group.failed) {
          const failedDomain = failure.input?.domain?.trim().toLowerCase();
          if (!failedDomain) continue;
          ledgerEvents.push({
            entityType: "company",
            entityKey: failedDomain,
            provider: "parallel",
            operation: "company_profile",
            completedAt: new Date(),
            outcome: "failed",
            normalizedPayload: null,
            rawPayload: { error: failure.error },
            sourceRunId: failure.runId,
          });
        }
      }
    }
  }

  const ledgerStats = warehouse
    ? await recordEnrichmentEventsBatch(ledgerEvents, warehouse)
    : { written: 0, skipped: ledgerEvents.length, eventIds: [] };

  // ── Phase B: Decoupled CRM projection pass from warehouse ledger ──────────────
  // Always runs in production even when `domains.length === 0`, so previously
  // failed CRM writes replay straight from `gtm.company_enrichment_current` at
  // $0.00 Parallel spend.
  const unsyncedRows: UnsyncedCompanyRow[] =
    warehouse && isProd
      ? await fetchUnsyncedCompanies(warehouse, {
          limit: payload?.fetchLimit ?? Math.max(defaultLimit, 1_000),
        })
      : devProjectionCandidates.map((company, idx) => ({
          eventId: ledgerStats.eventIds[idx] ?? `dev_${company.domain}`,
          company,
        }));

  if (submitted === 0 && unsyncedRows.length === 0) {
    await notifySlack(
      "ℹ️ *Company enrichment* — cohort is empty and all ledger rows are synced to CRM."
    );
    return {
      submitted: 0,
      completed: 0,
      failed: 0,
      taskgroupIds,
      ledgerStats: { written: ledgerStats.written, skipped: ledgerStats.skipped },
      crm: { ok: 0, skipped: 0, failed: 0, replayedFromLedger: 0 },
    };
  }

  const syncRecords: CrmSyncRecord[] = [];
  const pool = new AsyncWriterPool<UnsyncedCompanyRow>(
    ENRICHMENT_DEFAULTS.crmConcurrency,
    async (row) => {
      try {
        const res = await writeCompany(row.company);
        if (res.status === "written") {
          syncRecords.push({
            entityType: "company",
            entityKey: row.company.domain,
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
          entityType: "company",
          entityKey: row.company.domain,
          targetCrm: "attio",
          sourceEventId: row.eventId,
          status: "failed",
          lastError: (err as Error).message,
          syncedAt: null,
        });
        throw err;
      }
    },
    (row) => row.company.domain,
    1 // Single retry layer (attioFetch already handles HTTP 429/5xx retries)
  );

  pool.enqueue(unsyncedRows);
  pool.close();
  await pool.drain();

  if (warehouse && syncRecords.length > 0) {
    await recordCrmSyncResultsBatch(syncRecords, warehouse);
  }

  const wallSeconds = Math.max(1, Math.round((Date.now() - startedAt) / 1_000));
  const replayedFromLedger = Math.max(0, unsyncedRows.length - completed);

  const modeNote =
    submitted === 0 && unsyncedRows.length > 0
      ? `CRM replay from warehouse ledger (${unsyncedRows.length} pending) — $0.00 Parallel spend`
      : isResumed
        ? `Resumed Parallel taskgroup ${payload!.taskgroupId}`
        : isMock
          ? `Mock enrichment — ${domains.length} domain(s)`
          : isExplicit
            ? `Manual override — ${domains.length} domain(s)`
            : `Multi-user corporate domains not enriched in ${ENRICHMENT_DEFAULTS.recencyTtlDays}d (limit ${payload?.fetchLimit ?? defaultLimit})`;

  await notifySlack(
    formatEnrichmentSlackSummary({
      stage: "Company",
      modeNote,
      submitted,
      completed,
      failed,
      wallSeconds,
      processor,
      crm: {
        ok: pool.ok,
        skipped: pool.skipped,
        failed: pool.failed,
        firstError: pool.errors[0]
          ? `${pool.errors[0].id} — ${pool.errors[0].error}`
          : undefined,
      },
      ledger: { written: ledgerStats.written, skipped: ledgerStats.skipped },
    })
  );

  return {
    submitted,
    completed,
    failed,
    taskgroupIds,
    ledgerStats: { written: ledgerStats.written, skipped: ledgerStats.skipped },
    crm: {
      ok: pool.ok,
      skipped: pool.skipped,
      failed: pool.failed,
      replayedFromLedger,
    },
  };
}
