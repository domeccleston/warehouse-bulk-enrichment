import { buildPeopleCohortSql, ENRICHMENT_DEFAULTS } from "../config/cohorts";
import { calculateRunCost, formatEnrichmentSlackSummary } from "../domain/cost";
import { companyHintFromDomain } from "../domain/email-domains";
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
  projectBatchToCrm,
  type UnsyncedPersonRow,
} from "../ledger/crm-sync";
import {
  recordEnrichmentEventsBatch,
  type EnrichmentLedgerEvent,
} from "../ledger/events";
import { getWarehouseClient } from "../warehouse";
import type { WarehouseClient } from "../warehouse/types";
import {
  formatGroupFailureWarning,
  type FailedParallelGroup,
} from "./company-enrichment";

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
  executeGroup?: typeof executeParallelGroup<PersonInput, EnrichedPerson>;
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
  const crmEnabled = Boolean(
    deps.writePerson || (isProd && process.env.ATTIO_API_KEY)
  );
  const writePerson = deps.writePerson ?? writePersonToAttio;
  const notifySlack = deps.postSlack ?? postToSlack;
  const runParallelGroup = deps.executeGroup ?? executeParallelGroup;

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
  let ledgerWritten = 0;
  let ledgerSkipped = 0;
  const taskgroupIds: string[] = [];
  const failedGroups: FailedParallelGroup[] = [];
  const devProjectionCandidates: UnsyncedPersonRow[] = [];

  const flushLedgerEvents = async (
    events: EnrichmentLedgerEvent[],
    candidates: Array<{ email: string; person: EnrichedPerson; eventIndex: number }>
  ) => {
    if (events.length === 0) return;
    const stats = warehouse
      ? await recordEnrichmentEventsBatch(events, warehouse)
      : { written: 0, skipped: events.length, eventIds: [] as string[] };
    ledgerWritten += stats.written;
    ledgerSkipped += stats.skipped;
    for (const item of candidates) {
      devProjectionCandidates.push({
        eventId: stats.eventIds[item.eventIndex] ?? `dev_${item.email}`,
        email: item.email,
        person: item.person,
      });
    }
  };

  // ── Phase A: Enrich via Parallel (or mock) and persist each completed group ──
  if (isResumed || people.length > 0) {
    type Event = ParallelTaskEvent<PersonInput, EnrichedPerson>;

    if (isMock && !isResumed) {
      const mockRunPrefix = `mock_pe_${Date.now()}`;
      submitted = people.length;
      completed = people.length;
      const events: EnrichmentLedgerEvent[] = [];
      const candidates: Array<{ email: string; person: EnrichedPerson; eventIndex: number }> = [];
      for (const personInput of people) {
        const content = toEnrichedPerson(
          mockParallelPersonOutput(personInput.email),
          personInput.full_name
        );
        const outcome =
          content.employment_type === "No data found" ? "no_data" : "completed";
        const eventIndex = events.length;
        events.push({
          entityType: "person",
          entityKey: personInput.email,
          provider: "parallel",
          operation: "person_profile",
          completedAt: new Date(),
          outcome,
          normalizedPayload: content,
          rawPayload: content,
          sourceRunId: `${mockRunPrefix}_${personInput.email}`,
        });
        if (outcome === "completed") {
          candidates.push({ email: personInput.email, person: content, eventIndex });
        }
      }
      await flushLedgerEvents(events, candidates);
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

      const settled = await Promise.allSettled(
        chunks.map(async (inputs, idx) => {
          let createdTaskgroupId: string | undefined = isResumed
            ? payload!.taskgroupId
            : undefined;
          try {
            const group = await runParallelGroup({
              groupIndex: idx,
              inputs,
              inputSchema: PERSON_INPUT_SCHEMA,
              outputSchema: PERSON_OUTPUT_SCHEMA,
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
            const candidates: Array<{
              email: string;
              person: EnrichedPerson;
              eventIndex: number;
            }> = [];

            for (const evt of group.completed as Event[]) {
              const email = evt.input.input.email.trim().toLowerCase();
              const raw = evt.output!.content;
              const content = toEnrichedPerson(raw, evt.input.input.full_name);
              const outcome =
                content.employment_type === "No data found"
                  ? "no_data"
                  : "completed";
              const eventIndex = events.length;
              events.push({
                entityType: "person",
                entityKey: email,
                provider: "parallel",
                operation: "person_profile",
                completedAt: new Date(),
                outcome,
                normalizedPayload: content,
                rawPayload: raw,
                sourceRunId: evt.run.run_id,
              });
              if (outcome === "completed") {
                candidates.push({ email, person: content, eventIndex });
              }
            }

            for (const failure of group.failed) {
              const failedEmail = failure.input?.email?.trim().toLowerCase();
              if (!failedEmail) continue;
              events.push({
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

            await flushLedgerEvents(events, candidates);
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
        throw new Error(`All Parallel people enrichment groups failed: ${details}`);
      }
    }
  }

  // ── Phase B: Decoupled CRM projection pass from warehouse ledger ──────────────
  let unsyncedRows: UnsyncedPersonRow[] = [];
  if (crmEnabled) {
    unsyncedRows =
      warehouse && isProd
        ? await fetchUnsyncedPeople(warehouse, {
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
        ? "ℹ️ *People enrichment* — cohort is empty and all ledger rows are synced to CRM."
        : "ℹ️ *People enrichment* — cohort is empty (warehouse-only mode)."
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
        entityType: "person",
        rows: unsyncedRows,
        warehouse,
        getKey: (row) => row.email,
        getEventId: (row) => row.eventId,
        write: (row) => writePerson(row.email, row.person),
      })
    : { ok: 0, skipped: 0, failed: 0 };

  const wallSeconds = Math.max(1, Math.round((Date.now() - startedAt) / 1_000));
  const replayedFromLedger = crmEnabled
    ? Math.max(0, unsyncedRows.length - completed)
    : 0;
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
