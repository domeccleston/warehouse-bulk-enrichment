import { buildPeopleCohortSql, ENRICHMENT_DEFAULTS } from "../config/cohorts";
import { formatEnrichmentSlackSummary } from "../domain/cost";
import { companyHintFromDomain } from "../domain/email-domains";
import { AsyncWriterPool } from "../integrations/attio/pool";
import { writePersonToAttio } from "../integrations/attio/writers";
import {
  chunkArray,
  executeParallelGroup,
  type ParallelTaskEvent,
} from "../integrations/parallel/client";
import {
  PERSON_INPUT_SCHEMA,
  PERSON_OUTPUT_SCHEMA,
  type EnrichedPerson,
  type PersonInput,
} from "../integrations/parallel/people";
import { postToSlack } from "../integrations/slack";
import { recordEnrichmentEvent } from "../ledger/events";
import { getWarehouseClient } from "../warehouse";

export interface PeopleEnrichmentPayload {
  /** Max people to pull from the warehouse cohort queue. Ignored when `emails` is set. */
  fetchLimit?: number;
  /** Override headcount threshold for Stage 2 targeting (default 100). */
  minHeadcount?: number;
  /** Explicit override mode: enrich exact emails regardless of queue/recency. */
  emails?: string[];
}

export async function runPeopleEnrichment(payload?: PeopleEnrichmentPayload) {
  const startedAt = Date.now();
  const isDev = process.env.IS_DEV === "true";
  const defaultLimit = isDev ? 20 : 1_000;
  const processor = process.env.DEFAULT_PARALLEL_PROCESSOR ?? "base";
  const warehouse = getWarehouseClient();

  const isExplicit = (payload?.emails?.length ?? 0) > 0;
  const people: PersonInput[] = isExplicit
    ? [...new Set(payload!.emails!.map((e) => e.trim().toLowerCase()))]
        .filter((e) => e.includes("@"))
        .map((email) => {
          const domain = email.split("@")[1] ?? "";
          return { email, company: companyHintFromDomain(domain) };
        })
    : (
        await warehouse.query<{
          email: string;
          domain: string;
          full_name: string | null;
          company: string | null;
        }>(
          buildPeopleCohortSql({
            fetchLimit: payload?.fetchLimit ?? defaultLimit,
            force: false,
            dialect: warehouse.dialect,
            minHeadcount: payload?.minHeadcount,
          }),
          { name: "people-enrichment-cohort" }
        )
      ).map((r) => ({
        email: r.email.trim().toLowerCase(),
        company: r.company || companyHintFromDomain(r.domain),
        ...(r.full_name ? { full_name: r.full_name } : {}),
      }));

  if (people.length === 0) {
    await postToSlack("ℹ️ *People enrichment* — cohort is empty, nothing to do.");
    return { submitted: 0, completed: 0, failed: 0 };
  }

  const ledgerStats = { written: 0, skipped: 0 };
  type Event = ParallelTaskEvent<PersonInput, EnrichedPerson>;

  const pool = new AsyncWriterPool<Event>(
    ENRICHMENT_DEFAULTS.crmConcurrency,
    async (evt) => {
      const email = evt.input.input.email;
      const content = evt.output!.content;

      // Warehouse ledger first, CRM projection second.
      const persisted = await recordEnrichmentEvent(
        {
          entityType: "person",
          entityKey: email,
          provider: "parallel",
          operation: "person_profile",
          completedAt: new Date(),
          outcome:
            content.employment_type === "No data found"
              ? "no_data"
              : "completed",
          normalizedPayload: content,
          rawPayload: content,
          sourceRunId: evt.run.run_id,
        },
        warehouse
      );
      ledgerStats[persisted.status]++;

      return writePersonToAttio(email, content);
    },
    (evt) => evt.input.input.email
  );

  const chunks = chunkArray(people, ENRICHMENT_DEFAULTS.parallelGroups);

  let groupResults;
  try {
    groupResults = await Promise.all(
      chunks.map((inputs, idx) =>
        executeParallelGroup<PersonInput, EnrichedPerson>({
          groupIndex: idx,
          inputs,
          inputSchema: PERSON_INPUT_SCHEMA,
          outputSchema: PERSON_OUTPUT_SCHEMA,
          processor,
          onCompleted: (evt) => pool.enqueue([evt]),
        })
      )
    );
  } finally {
    pool.close();
    await pool.drain();
  }

  const submitted = groupResults.reduce((s, r) => s + r.submitted, 0);
  const completed = groupResults.reduce((s, r) => s + r.completed.length, 0);
  const failed = groupResults.reduce((s, r) => s + r.failed.length, 0);
  const wallSeconds = Math.max(1, Math.round((Date.now() - startedAt) / 1_000));

  const minHeadcount =
    payload?.minHeadcount ?? ENRICHMENT_DEFAULTS.minCompanyHeadcountForPeople;
  const modeNote = isExplicit
    ? `Manual override — ${people.length} email(s)`
    : `People at companies with >=${minHeadcount} headcount, not enriched in ${ENRICHMENT_DEFAULTS.recencyTtlDays}d (limit ${payload?.fetchLimit ?? defaultLimit})`;

  await postToSlack(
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
      ledger: ledgerStats,
    })
  );

  return { submitted, completed, failed, ledgerStats, crm: { ok: pool.ok, skipped: pool.skipped, failed: pool.failed } };
}
