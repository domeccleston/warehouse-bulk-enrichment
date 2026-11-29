import { buildCompanyCohortSql, ENRICHMENT_DEFAULTS } from "../config/cohorts";
import { formatEnrichmentSlackSummary } from "../domain/cost";
import { AsyncWriterPool } from "../integrations/attio/pool";
import { writeCompanyToAttio } from "../integrations/attio/writers";
import {
  chunkArray,
  executeParallelGroup,
  type ParallelTaskEvent,
} from "../integrations/parallel/client";
import {
  COMPANY_INPUT_SCHEMA,
  COMPANY_OUTPUT_SCHEMA,
  toEnrichedCompany,
  type CompanyInput,
  type ParallelCompanyOutput,
} from "../integrations/parallel/company";
import { postToSlack } from "../integrations/slack";
import { recordEnrichmentEvent } from "../ledger/events";
import { getWarehouseClient } from "../warehouse";

export interface CompanyEnrichmentPayload {
  /** Max domains to pull from the warehouse cohort queue. Ignored when `domains` is set. */
  fetchLimit?: number;
  /** Explicit override mode: bypasses the warehouse queue & 365-day recency filter. */
  domains?: string[];
}

const DOMAIN_REGEX =
  /^(?=.{1,253}$)(?:[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?\.)+[a-z]{2,63}$/;

export async function runCompanyEnrichment(payload?: CompanyEnrichmentPayload) {
  const startedAt = Date.now();
  const isDev = process.env.IS_DEV === "true";
  const defaultLimit = isDev ? 20 : 1_000;
  const processor = process.env.DEFAULT_PARALLEL_PROCESSOR ?? "base";
  const warehouse = getWarehouseClient();

  const isExplicit = (payload?.domains?.length ?? 0) > 0;
  const domains = isExplicit
    ? [
        ...new Set(
          payload!.domains!
            .map((d) => d.trim().toLowerCase())
            .filter((d) => DOMAIN_REGEX.test(d))
        ),
      ]
    : (
        await warehouse.query<{ domain: string }>(
          buildCompanyCohortSql({
            fetchLimit: payload?.fetchLimit ?? defaultLimit,
            force: false,
            dialect: warehouse.dialect,
          }),
          { name: "company-enrichment-cohort" }
        )
      ).map((r) => r.domain.trim().toLowerCase());

  if (domains.length === 0) {
    await postToSlack("ℹ️ *Company enrichment* — cohort is empty, nothing to do.");
    return { submitted: 0, completed: 0, failed: 0 };
  }

  const ledgerStats = { written: 0, skipped: 0 };
  type Event = ParallelTaskEvent<CompanyInput, ParallelCompanyOutput>;

  // Write to the warehouse ledger FIRST (source of truth), then project to CRM.
  // If a CRM write fails and retries, we never pay Parallel twice.
  const pool = new AsyncWriterPool<Event>(
    ENRICHMENT_DEFAULTS.crmConcurrency,
    async (evt) => {
      const domain = evt.input.input.domain;
      const raw = evt.output!.content;
      const company = toEnrichedCompany(domain, raw);

      const persisted = await recordEnrichmentEvent(
        {
          entityType: "company",
          entityKey: domain,
          provider: "parallel",
          operation: "company_profile",
          completedAt: new Date(),
          outcome: "completed",
          normalizedPayload: company,
          rawPayload: raw,
          sourceRunId: evt.run.run_id,
        },
        warehouse
      );
      ledgerStats[persisted.status]++;

      return writeCompanyToAttio(company);
    },
    (evt) => evt.input.input.domain
  );

  const chunks = chunkArray(
    domains.map((domain) => ({ domain })),
    ENRICHMENT_DEFAULTS.parallelGroups
  );

  let groupResults;
  try {
    groupResults = await Promise.all(
      chunks.map((inputs, idx) =>
        executeParallelGroup<CompanyInput, ParallelCompanyOutput>({
          groupIndex: idx,
          inputs,
          inputSchema: COMPANY_INPUT_SCHEMA,
          outputSchema: COMPANY_OUTPUT_SCHEMA,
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

  const modeNote = isExplicit
    ? `Manual override — ${domains.length} domain(s)`
    : `Multi-user corporate domains not enriched in ${ENRICHMENT_DEFAULTS.recencyTtlDays}d (limit ${payload?.fetchLimit ?? defaultLimit})`;

  await postToSlack(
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
      ledger: ledgerStats,
    })
  );

  return { submitted, completed, failed, ledgerStats, crm: { ok: pool.ok, skipped: pool.skipped, failed: pool.failed } };
}
