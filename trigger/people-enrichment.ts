import { schedules, task } from "@trigger.dev/sdk/v3";
import {
  runPeopleEnrichment,
  type PeopleEnrichmentPayload,
} from "../src/pipelines/people-enrichment";

export const peopleEnrichmentTask = task({
  id: "people-enrichment",
  maxDuration: 3600,
  run: async (payload?: PeopleEnrichmentPayload) => runPeopleEnrichment(payload),
});

const scheduleConfig = {
  id: "people-enrichment-schedule",
  maxDuration: 3600,
  run: async () => {
    await peopleEnrichmentTask.trigger({});
  },
};

/**
 * Runs 30 minutes after Stage 1 (`company-enrichment-schedule`) so newly
 * enriched companies with >=100 headcount are immediately eligible.
 */
export const peopleEnrichmentSchedule =
  process.env.ENVIRONMENT === "production"
    ? schedules.task({ ...scheduleConfig, cron: "30 5 * * *" })
    : task(scheduleConfig);
