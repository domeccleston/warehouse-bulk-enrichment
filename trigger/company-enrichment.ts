import { schedules, task } from "@trigger.dev/sdk/v3";
import {
  runCompanyEnrichment,
  type CompanyEnrichmentPayload,
} from "../src/pipelines/company-enrichment";

export const companyEnrichmentTask = task({
  id: "company-enrichment",
  maxDuration: 3600,
  run: async (payload?: CompanyEnrichmentPayload) => runCompanyEnrichment(payload),
});

const scheduleConfig = {
  id: "company-enrichment-schedule",
  maxDuration: 3600,
  run: async () => {
    await companyEnrichmentTask.trigger({});
  },
};

/**
 * Safety guard: only register a live cron schedule in production.
 * Staging / preview deployments expose the same ID as a manual-only task.
 */
export const companyEnrichmentSchedule =
  process.env.ENVIRONMENT === "production"
    ? schedules.task({ ...scheduleConfig, cron: "0 5 * * *" })
    : task(scheduleConfig);
