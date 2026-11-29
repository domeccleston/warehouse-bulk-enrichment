import { describe, expect, test } from "bun:test";
import { mockParallelCompanyOutput } from "../integrations/parallel/company";
import type { WarehouseClient } from "../warehouse/types";
import { runCompanyEnrichment } from "./company-enrichment";
import { runPeopleEnrichment } from "./people-enrichment";
import { runScoreCompanies } from "./score-companies";

describe("pipeline operational invariants", () => {
  test("persists completed Parallel Task Groups to ledger even when another group times out, and surfaces failed taskgroup_id", async () => {
    const prevEnv = process.env.ENVIRONMENT;
    const prevAttio = process.env.ATTIO_API_KEY;
    process.env.ENVIRONMENT = "production";
    delete process.env.ATTIO_API_KEY;

    const executedSql: string[] = [];
    const slackMessages: string[] = [];
    const fakeWarehouse: WarehouseClient = {
      dialect: "postgres",
      query: async () => [],
      execute: async (sql) => {
        executedSql.push(sql);
      },
    };

    try {
      const result = await runCompanyEnrichment(
        { domains: ["stripe.com", "monzo.com"] },
        {
          warehouse: fakeWarehouse,
          postSlack: async (text) => {
            slackMessages.push(text);
          },
          executeGroup: async (opts) => {
            if (opts.groupIndex === 1) {
              opts.onTaskgroupCreated?.("tg_timed_out_1");
              throw new Error(
                "Parallel taskgroup tg_timed_out_1 exceeded poll timeout of 50ms"
              );
            }
            opts.onTaskgroupCreated?.("tg_ok_0");
            const domain = opts.inputs[0]!.domain;
            return {
              taskgroupId: "tg_ok_0",
              submitted: 1,
              completed: [
                {
                  input: { input: { domain } },
                  run: { status: "completed", run_id: "run_ok_0", error: null },
                  output: { content: mockParallelCompanyOutput(domain) },
                },
              ],
              failed: [],
            };
          },
        }
      );

      // Group 0's paid result was persisted immediately despite Group 1's timeout
      expect(result.completed).toBe(1);
      expect(result.ledgerStats?.written).toBe(1);
      expect(executedSql.some((s) => s.includes("INSERT INTO gtm.enrichment_events"))).toBe(true);
      expect(result.failedGroups).toEqual([
        {
          groupIndex: 1,
          taskgroupId: "tg_timed_out_1",
          error: "Parallel taskgroup tg_timed_out_1 exceeded poll timeout of 50ms",
        },
      ]);
      expect(slackMessages[0]).toContain("--taskgroup-id tg_timed_out_1");
    } finally {
      process.env.ENVIRONMENT = prevEnv;
      if (prevAttio !== undefined) process.env.ATTIO_API_KEY = prevAttio;
    }
  });

  test("short-circuits Phase B cleanly in warehouse-only mode (ATTIO_API_KEY unset) with zero unsynced queries or replay spam", async () => {
    const prevEnv = process.env.ENVIRONMENT;
    const prevAttio = process.env.ATTIO_API_KEY;
    process.env.ENVIRONMENT = "production";
    delete process.env.ATTIO_API_KEY;

    const queryNames: string[] = [];
    const slackMessages: string[] = [];
    const fakeWarehouse: WarehouseClient = {
      dialect: "postgres",
      query: async (_sql, opts) => {
        if (opts?.name) queryNames.push(opts.name);
        return [];
      },
      execute: async () => {},
    };

    try {
      const s1 = await runCompanyEnrichment(
        { fetchLimit: 10 },
        { warehouse: fakeWarehouse, postSlack: async (t) => void slackMessages.push(t) }
      );
      const s2 = await runPeopleEnrichment(
        { fetchLimit: 10 },
        { warehouse: fakeWarehouse, postSlack: async (t) => void slackMessages.push(t) }
      );
      const s3 = await runScoreCompanies(
        { limit: 10 },
        { warehouse: fakeWarehouse, postSlack: async (t) => void slackMessages.push(t) }
      );

      expect(queryNames.some((n) => n.startsWith("fetch-unsynced"))).toBe(false);
      expect(s1.crm?.replayedFromLedger).toBe(0);
      expect(s2.crm?.replayedFromLedger).toBe(0);
      expect(s3.crm?.replayedFromLedger).toBe(0);
      expect(slackMessages.every((m) => !m.includes("CRM replay"))).toBe(true);
    } finally {
      process.env.ENVIRONMENT = prevEnv;
      if (prevAttio !== undefined) process.env.ATTIO_API_KEY = prevAttio;
    }
  });
});
