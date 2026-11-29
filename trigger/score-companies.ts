import { schedules, task } from "@trigger.dev/sdk/v3";
import {
  runScoreCompanies,
  type ScoreCompaniesPayload,
} from "../src/pipelines/score-companies";

export const scoreCompaniesTask = task({
  id: "score-companies",
  maxDuration: 1800,
  run: async (payload: ScoreCompaniesPayload = {}, { ctx }) =>
    runScoreCompanies({ ...payload, sourceRunId: ctx.run.id }),
});

const scheduleConfig = {
  id: "score-companies-schedule",
  maxDuration: 1800,
  run: async () => {
    await scoreCompaniesTask.trigger({});
  },
};

/**
 * Runs at 06:00 UTC after Stage 1 (05:00) and Stage 2 (05:30).
 * Reads directly from the warehouse ledger views—no CRM sync wait required.
 */
export const scoreCompaniesSchedule =
  process.env.ENVIRONMENT === "production"
    ? schedules.task({ ...scheduleConfig, cron: "0 6 * * *" })
    : task(scheduleConfig);
