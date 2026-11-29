import { schedules, task } from "@trigger.dev/sdk/v3";
import { companyEnrichmentTask } from "./company-enrichment";
import { peopleEnrichmentTask } from "./people-enrichment";
import { scoreCompaniesTask } from "./score-companies";

export interface DailyPipelinePayload {
  fetchLimit?: number;
  minHeadcount?: number;
  scoreLimit?: number;
}

/**
 * Orchestrated daily GTM pipeline chaining Stage 1 -> Stage 2 -> Stage 3 via
 * `triggerAndWait` instead of blind fixed-offset cron jobs.
 *
 * Benefits over independent 05:00 / 05:30 / 06:00 crons:
 * - Stage 2 always sees Stage 1's newly enriched companies even if Stage 1 takes >30m.
 * - Stage 3 starts immediately once Stage 2 finishes rather than idling until 06:00.
 * - `concurrencyLimit: 1` prevents overlapping runs from double-billing Parallel.
 */
export const dailyPipelineTask = task({
  id: "daily-pipeline",
  maxDuration: 7200,
  queue: { concurrencyLimit: 1 },
  run: async (payload: DailyPipelinePayload = {}) => {
    const stage1 = await companyEnrichmentTask
      .triggerAndWait({ fetchLimit: payload.fetchLimit })
      .unwrap();

    const stage2 = await peopleEnrichmentTask
      .triggerAndWait({
        fetchLimit: payload.fetchLimit,
        minHeadcount: payload.minHeadcount,
      })
      .unwrap();

    const stage3 = await scoreCompaniesTask
      .triggerAndWait({ limit: payload.scoreLimit })
      .unwrap();

    return { stage1, stage2, stage3 };
  },
});

const scheduleConfig = {
  id: "daily-pipeline-schedule",
  maxDuration: 7200,
  queue: { concurrencyLimit: 1 },
  run: async () => {
    await dailyPipelineTask.trigger({});
  },
};

/**
 * Safety guard: only register a live cron schedule in production.
 * Staging / preview deployments expose the same ID as a manual-only task.
 */
export const dailyPipelineSchedule =
  process.env.ENVIRONMENT === "production"
    ? schedules.task({ ...scheduleConfig, cron: "0 5 * * *" })
    : task(scheduleConfig);
