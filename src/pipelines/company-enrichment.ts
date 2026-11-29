import { buildCompanyCohortSql, ENRICHMENT_DEFAULTS } from "../config/cohorts";
import { calculateRunCost, formatEnrichmentSlackSummary } from "../domain/cost";
import { VALID_DOMAIN_REGEX } from "../domain/email-domains";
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
  projectBatchToCrm,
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

export interface FailedParallelGroup {
  groupIndex: number;
  taskgroupId?: string;
  error: string;
}

export interface CompanyEnrichmentDeps {
  warehouse?: WarehouseClient;
  writeCompany?: (company: EnrichedCompany) => Promise<AttioWriteOutcome>;
  postSlack?: (text: string) => Promise<void>;
  executeGroup?: typeof executeParallelGroup<CompanyInput, ParallelCompanyOutput>;
}

export function formatGroupFailureWarning(failure: FailedParallelGroup): string {
  const resume = failure.taskgroupId
    ? ` — resume with --taskgroup-id ${failure.taskgroupId}`
    : "";
  return `Parallel group ${failure.groupIndex} failed (${failure.error})${resume}`;
}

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
  const crmEnabled = Boolean(
    deps.writeCompany || (isProd && process.env.ATTIO_API_KEY)
  );
  const writeCompany = deps.writeCompany ?? writeCompanyToAttio;
  const notifySlack = deps.postSlack ?? postToSlack;
  const runParallelGroup = deps.executeGroup ?? executeParallelGroup;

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
              .filter((d) => VALID_DOMAIN_REGEX.test(d))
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
  let ledgerWritten = 0;
  let ledgerSkipped = 0;
  const taskgroupIds: string[] = [];
  const failedGroups: FailedParallelGroup[] = [];
  const devProjectionCandidates: Array<{ eventId: string; company: EnrichedCompany }> = [];

  const flushLedgerEvents = async (
    events: EnrichmentLedgerEvent[],
    companies: EnrichedCompany[]
  ) => {
    if (events.length === 0) return;
    const stats = warehouse
      ? await recordEnrichmentEventsBatch(events, warehouse)
      : { written: 0, skipped: events.length, eventIds: [] as string[] };
    ledgerWritten += stats.written;
    ledgerSkipped += stats.skipped;
    companies.forEach((company, idx) => {
      devProjectionCandidates.push({
        eventId: stats.eventIds[idx] ?? `dev_${company.domain}`,
        company,
      });
    });
  };

  // ── Phase A: Enrich via Parallel (or mock) and persist each completed group ──
  if (isResumed || domains.length > 0) {
    type Event = ParallelTaskEvent<CompanyInput, ParallelCompanyOutput>;

    if (isMock && !isResumed) {
      const mockRunPrefix = `mock_co_${Date.now()}`;
      submitted = domains.length;
      completed = domains.length;
      const events: EnrichmentLedgerEvent[] = [];
      const companies: EnrichedCompany[] = [];
      for (const domain of domains) {
        const raw = mockParallelCompanyOutput(domain);
        const company = toEnrichedCompany(domain, raw);
        companies.push(company);
        events.push({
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
      await flushLedgerEvents(events, companies);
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

      // Flush each completed Task Group immediately so a timeout or error in
      // one group never discards paid enrichments from the other groups.
      const settled = await Promise.allSettled(
        chunks.map(async (inputs, idx) => {
          let createdTaskgroupId: string | undefined = isResumed
            ? payload!.taskgroupId
            : undefined;
          try {
            const group = await runParallelGroup({
              groupIndex: idx,
              inputs,
              inputSchema: COMPANY_INPUT_SCHEMA,
              outputSchema: COMPANY_OUTPUT_SCHEMA,
              processor,
              existingTaskgroupId: isResumed ? payload!.taskgroupId : undefined,
              onTaskgroupCreated: (id) => {
                createdTaskgroupId = id;
                if (!taskgroupIds.includes(id)) taskgroupIds.push(id);
              },
            });

            if (!taskgroupIds.includes(group.taskgroupId)) {
              taskgroupIds.push(group.taskgroupId);
            }
            submitted += group.submitted;
            completed += group.completed.length;
            failed += group.failed.length;

            const events: EnrichmentLedgerEvent[] = [];
            const companies: EnrichedCompany[] = [];

            for (const evt of group.completed as Event[]) {
              const domain = evt.input.input.domain;
              const raw = evt.output!.content;
              const company = toEnrichedCompany(domain, raw);
              companies.push(company);
              events.push({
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
              events.push({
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

            await flushLedgerEvents(events, companies);
          } catch (err) {
            failedGroups.push({
              groupIndex: idx,
              taskgroupId: createdTaskgroupId,
              error: (err as Error).message,
            });
            throw err;
          }
        })
      );

      if (settled.length > 0 && failedGroups.length === settled.length) {
        const details = failedGroups.map(formatGroupFailureWarning).join("; ");
        throw new Error(`All Parallel company enrichment groups failed: ${details}`);
      }
    }
  }

  // ── Phase B: Decoupled CRM projection pass from warehouse ledger ──────────────
  // Short-circuits cleanly in warehouse-only mode (`ATTIO_API_KEY` unset) so we
  // never query unsynced rows or spam Slack with replay alerts.
  let unsyncedRows: UnsyncedCompanyRow[] = [];
  if (crmEnabled) {
    unsyncedRows =
      warehouse && isProd
        ? await fetchUnsyncedCompanies(warehouse, {
            limit: payload?.fetchLimit ?? Math.max(defaultLimit, 1_000),
          })
        : devProjectionCandidates;
  } else if (completed > 0) {
    console.log(
      `[attio:skip] CRM projection disabled (${isProd ? "ATTIO_API_KEY not set — warehouse-only mode" : `ENVIRONMENT=${process.env.ENVIRONMENT ?? "unset"}`})`
    );
  }

  if (submitted === 0 && unsyncedRows.length === 0 && failedGroups.length === 0) {
    await notifySlack(
      crmEnabled
        ? "ℹ️ *Company enrichment* — cohort is empty and all ledger rows are synced to CRM."
        : "ℹ️ *Company enrichment* — cohort is empty (warehouse-only mode)."
    );
    return {
      submitted: 0,
      completed: 0,
      failed: 0,
      taskgroupIds,
      failedGroups,
      ledgerStats: { written: ledgerWritten, skipped: ledgerSkipped },
      crm: { ok: 0, skipped: 0, failed: 0, replayedFromLedger: 0 },
    };
  }

  const crmResult = crmEnabled
    ? await projectBatchToCrm({
        entityType: "company",
        rows: unsyncedRows,
        warehouse,
        getKey: (row) => row.company.domain,
        getEventId: (row) => row.eventId,
        write: (row) => writeCompany(row.company),
      })
    : { ok: 0, skipped: 0, failed: 0 };

  const wallSeconds = Math.max(1, Math.round((Date.now() - startedAt) / 1_000));
  const replayedFromLedger = crmEnabled
    ? Math.max(0, unsyncedRows.length - completed)
    : 0;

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
      isMock,
      crmEnabled,
      crm: crmResult,
      ledger: { written: ledgerWritten, skipped: ledgerSkipped },
      warnings: failedGroups.map(formatGroupFailureWarning),
    })
  );

  return {
    submitted,
    completed,
    failed,
    taskgroupIds,
    failedGroups,
    ledgerStats: { written: ledgerWritten, skipped: ledgerSkipped },
    crm: {
      ok: crmResult.ok,
      skipped: crmResult.skipped,
      failed: crmResult.failed,
      replayedFromLedger,
    },
  };
}
