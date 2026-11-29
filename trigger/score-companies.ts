import { task } from "@trigger.dev/sdk/v3";
import {
  runScoreCompanies,
  type ScoreCompaniesPayload,
} from "../src/pipelines/score-companies";

export const scoreCompaniesTask = task({
  id: "score-companies",
  maxDuration: 1800,
  queue: { concurrencyLimit: 1 },
  run: async (payload: ScoreCompaniesPayload = {}, { ctx }) =>
    runScoreCompanies({ ...payload, sourceRunId: ctx.run.id }),
});
