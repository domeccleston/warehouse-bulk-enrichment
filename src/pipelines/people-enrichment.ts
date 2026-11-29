import { buildPeopleCohortSql, ENRICHMENT_DEFAULTS } from "../config/cohorts";
import { calculateRunCost, formatEnrichmentSlackSummary } from "../domain/cost";
import { companyHintFromDomain } from "../domain/email-domains";
import { AsyncWriterPool } from "../integrations/attio/pool";
import {
  writePersonToAttio,
  type AttioWriteOutcome,
} from "../integrations/attio/writers";
import {
  checkRunSpendBudget,
  chunkArray,
  executeParallelGroup,
  type ParallelTaskEvent,
} from "../integrations/parallel/client";
import {
  mockParallelPersonOutput,
  PERSON_INPUT_SCHEMA,
  PERSON_OUTPUT_SCHEMA,
  toEnrichedPerson,
  type EnrichedPerson,
  type PersonInput,
} from "../integrations/parallel/people";
import { postToSlack } from "../integrations/slack";
import {
  fetchUnsyncedPeople,
  recordCrmSyncResultsBatch,
  type CrmSyncRecord,
  type UnsyncedPersonRow,
} from "../ledger/crm-sync";
import {
  recordEnrichmentEventsBatch,
  type EnrichmentLedgerEvent,
} from "../ledger/events";
import { getWarehouseClient } from "../warehouse";
import type { WarehouseClient } from "../warehouse/types";

export interface PeopleEnrichmentPayload {
  /** Max people to pull from the warehouse cohort queue. Ignored when `emails` is set. */
  fetchLimit?: number;
  /** Override headcount threshold for Stage 2 targeting (default 100). */
  minHeadcount?: number;
  /** Explicit override mode: enrich exact emails regardless of queue/recency. */
  emails?: string[];
  /** Use deterministic local mock enrichments instead of calling Parallel AI. */
  mock?: boolean;
  /** Inspect cohort & estimated cost without calling Parallel or writing anywhere. */
  dryRun?: boolean;
  /** Resume polling/streaming an already-created Parallel Task Group without re-paying. */
  taskgroupId?: string;
  /** Optional override for `MAX_RUN_SPEND_USD` pre-flight cap. */
  maxSpendUsd?: number | null;
}

export interface PeopleEnrichmentDeps {
  warehouse?: WarehouseClient;
  writePerson?: (email: string, person: EnrichedPerson) => Promise<AttioWriteOutcome>;
  postSlack?: (text: string) => Promise<void>;
}

export async function runPeopleEnrichment(
  payload?: PeopleEnrichmentPayload,
  deps: PeopleEnrichmentDeps = {}
) {
  const startedAt = Date.now();
  const isDev = process.env.IS_DEV === "true";
  const isProd = process.env.ENVIRONMENT === "production";
  const defaultLimit = isDev ? 20 : 1_000;
  const processor = process.env.DEFAULT_PARALLEL_PROCESSOR ?? "base";
  const isMock = Boolean(payload?.mock);
  const isDryRun = Boolean(payload?.dryRun);
  const isResumed = Boolean(payload?.taskgroupId);
  const isExplicit = (payload?.emails?.length ?? 0) > 0;
  const writePerson = deps.writePerson ?? writePersonToAttio;
  const notifySlack = deps.postSlack ?? postToSlack;

  const needsWarehouse = !isExplicit || isProd || Boolean(deps.warehouse);
  const warehouse = needsWarehouse
    ? (deps.warehouse ?? getWarehouseClient())
    : null;

  const people: PersonInput[] = isResumed
    ? []
    : isExplicit
      ? [...new Set(payload!.emails!.map((e) => e.trim().toLowerCase()))]
          .filter((e) => e.includes("@"))
          .map((email) => {
            const domain = email.split("@")[1] ?? "";
            return { email, company: companyHintFromDomain(domain) };
          })
      : (
          await warehouse!.query<{
            email: string;
            domain: string;
            full_name: string | null;
            company: string | null;
          }>(
            buildPeopleCohortSql({
              fetchLimit: payload?.fetchLimit ?? defaultLimit,
              force: false,
              dialect: warehouse!.dialect,
              minHeadcount: payload?.minHeadcount,
            }),
            { name: "people-enrichment-cohort" }
          )
        ).map((r) => ({
          email: r.email.trim().toLowerCase(),
          company: r.company || companyHintFromDomain(r.domain),
          ...(r.full_name ? { full_name: r.full_name } : {}),
        }));

  if (isDryRun) {
    const cost = calculateRunCost({
      submitted: people.length,
      processor,
      wallSeconds: 1,
    });
    console.log(
      `[dry-run] People enrichment: ${people.length} person(s) queued | est. Parallel ${cost.parallelLabel}`
    );
    if (people.length > 0) {
      console.log(
        `[dry-run] Sample emails: ${people
          .slice(0, 10)
          .map((p) => p.email)
          .join(", ")}`
      );
    }
    return {
      dryRun: true,
      queued: people.length,
      emails: people.map((p) => p.email),
      estimatedParallelCostUsd: cost.parallelCostUsd,
    };
  }

  let submitted = 0;
  let completed = 0;
  let failed = 0;
  const taskgroupIds: string[] = [];
  const ledgerEvents: EnrichmentLedgerEvent[] = [];
  const devProjectionCandidates: Array<{ email: string; person: EnrichedPerson }> = [];

  // ── Phase A: Enrich via Parallel (or mock) and batch-write to warehouse ledger ──
  if (isResumed || people.length > 0) {
    type Event = ParallelTaskEvent<PersonInput, EnrichedPerson>;

    if (isMock && !isResumed) {
      const mockRunPrefix = `mock_pe_${Date.now()}`;
      submitted = people.length;
      completed = people.length;
      for (const personInput of people) {
        const content = toEnrichedPerson(mockParallelPersonOutput(personInput.email));
        devProjectionCandidates.push({ email: personInput.email, person: content });
        ledgerEvents.push({
          entityType: "person",
          entityKey: personInput.email,
          provider: "parallel",
          operation: "person_profile",
          completedAt: new Date(),
          outcome:
            content.employment_type === "No data found" ? "no_data" : "completed",
          normalizedPayload: content,
          rawPayload: content,
          sourceRunId: `${mockRunPrefix}_${personInput.email}`,
        });
      }
    } else {
      if (!isResumed) {
        checkRunSpendBudget({
          itemCount: people.length,
          processor,
          maxSpendUsd: payload?.maxSpendUsd,
        });
      }

      const chunks = isResumed
        ? [[]]
        : chunkArray(people, ENRICHMENT_DEFAULTS.parallelGroups);

      const groupResults = await Promise.all(
        chunks.map((inputs, idx) =>
          executeParallelGroup<PersonInput, EnrichedPerson>({
            groupIndex: idx,
            inputs,
            inputSchema: PERSON_INPUT_SCHEMA,
            outputSchema: PERSON_OUTPUT_SCHEMA,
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
          const email = evt.input.input.email.trim().toLowerCase();
          const raw = evt.output!.content;
          const content = toEnrichedPerson(raw);
          devProjectionCandidates.push({ email, person: content });
          ledgerEvents.push({
            entityType: "person",
            entityKey: email,
            provider: "parallel",
            operation: "person_profile",
            completedAt: new Date(),
            outcome:
              content.employment_type === "No data found" ? "no_data" : "completed",
            normalizedPayload: content,
            rawPayload: raw,
            sourceRunId: evt.run.run_id,
          });
        }

        for (const failure of group.failed) {
          const failedEmail = failure.input?.email?.trim().toLowerCase();
          if (!failedEmail) continue;
          ledgerEvents.push({
            entityType: "person",
            entityKey: failedEmail,
            provider: "parallel",
            operation: "person_profile",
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
  const unsyncedRows: UnsyncedPersonRow[] =
    warehouse && isProd
      ? await fetchUnsyncedPeople(warehouse, {
          limit: payload?.fetchLimit ?? Math.max(defaultLimit, 1_000),
        })
      : devProjectionCandidates.map((item, idx) => ({
          eventId: ledgerStats.eventIds[idx] ?? `dev_${item.email}`,
          email: item.email,
          person: item.person,
        }));

  if (submitted === 0 && unsyncedRows.length === 0) {
    await notifySlack(
      "ℹ️ *People enrichment* — cohort is empty and all ledger rows are synced to CRM."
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
  const pool = new AsyncWriterPool<UnsyncedPersonRow>(
    ENRICHMENT_DEFAULTS.crmConcurrency,
    async (row) => {
      try {
        const res = await writePerson(row.email, row.person);
        if (res.status === "written") {
          syncRecords.push({
            entityType: "person",
            entityKey: row.email,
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
          entityType: "person",
          entityKey: row.email,
          targetCrm: "attio",
          sourceEventId: row.eventId,
          status: "failed",
          lastError: (err as Error).message,
          syncedAt: null,
        });
        throw err;
      }
    },
    (row) => row.email,
    1
  );

  pool.enqueue(unsyncedRows);
  pool.close();
  await pool.drain();

  if (warehouse && syncRecords.length > 0) {
    await recordCrmSyncResultsBatch(syncRecords, warehouse);
  }

  const wallSeconds = Math.max(1, Math.round((Date.now() - startedAt) / 1_000));
  const replayedFromLedger = Math.max(0, unsyncedRows.length - completed);
  const minHeadcount =
    payload?.minHeadcount ?? ENRICHMENT_DEFAULTS.minCompanyHeadcountForPeople;

  const modeNote =
    submitted === 0 && unsyncedRows.length > 0
      ? `CRM replay from warehouse ledger (${unsyncedRows.length} pending) — $0.00 Parallel spend`
      : isResumed
        ? `Resumed Parallel taskgroup ${payload!.taskgroupId}`
        : isMock
          ? `Mock enrichment — ${people.length} email(s)`
          : isExplicit
            ? `Manual override — ${people.length} email(s)`
            : `People at companies with >=${minHeadcount} headcount, not enriched in ${ENRICHMENT_DEFAULTS.recencyTtlDays}d (limit ${payload?.fetchLimit ?? defaultLimit})`;

  await notifySlack(
    formatEnrichmentSlackSummary({
      stage: "People",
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
