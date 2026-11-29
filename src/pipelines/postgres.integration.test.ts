import { afterAll, beforeAll, describe, expect, test } from "bun:test";
import { readFileSync } from "node:fs";
import { join } from "node:path";
import { buildCompanyCohortSql } from "../config/cohorts";
import { recordEnrichmentEventsBatch } from "../ledger/events";
import { parseSqlStatements, runMigrations } from "../warehouse/migrations";
import { PostgresWarehouseClient } from "../warehouse/postgres";
import { runCompanyEnrichment } from "./company-enrichment";
import { runPeopleEnrichment } from "./people-enrichment";
import { runScoreCompanies } from "./score-companies";

const DATABASE_URL = process.env.DATABASE_URL;
const describePg = DATABASE_URL ? describe : describe.skip;

describePg("PostgreSQL integration: migrations, view safety, and ledger-to-CRM replay", () => {
  let client: PostgresWarehouseClient;
  const prevEnv = process.env.ENVIRONMENT;
  const prevDev = process.env.IS_DEV;

  beforeAll(async () => {
    client = new PostgresWarehouseClient(DATABASE_URL);
    await client.execute("DROP SCHEMA IF EXISTS gtm CASCADE");
    await client.execute("DROP SCHEMA IF EXISTS analytics CASCADE");
  });

  afterAll(async () => {
    process.env.ENVIRONMENT = prevEnv;
    process.env.IS_DEV = prevDev;
    await client.close();
  });

  test("applies all Postgres migrations idempotently and seeds analytics.*", async () => {
    const migrationsDir = join(process.cwd(), "sql", "postgres");
    const first = await runMigrations(client, migrationsDir);
    expect(first.applied).toEqual([
      "001-enrichment-ledger.sql",
      "002-score-snapshots.sql",
      "003-crm-sync-state.sql",
    ]);
    expect(first.skipped).toEqual([]);

    const second = await runMigrations(client, migrationsDir);
    expect(second.applied).toEqual([]);
    expect(second.skipped).toEqual(first.applied);

    const seedSql = readFileSync(join(migrationsDir, "seed-local.sql"), "utf8");
    for (const stmt of parseSqlStatements(seedSql)) {
      await client.execute(stmt);
    }
    const [countRow] = await client.query<{ cnt: string }>(
      "SELECT COUNT(*) AS cnt FROM analytics.users"
    );
    expect(Number(countRow?.cnt)).toBeGreaterThan(10);
  });

  test("guards view integer casts against malformed JSON and enforces failed cooldown", async () => {
    process.env.ENVIRONMENT = "production";

    await recordEnrichmentEventsBatch(
      [
        {
          entityType: "company",
          entityKey: "malformed.example",
          provider: "parallel",
          operation: "company_profile",
          completedAt: new Date(),
          outcome: "completed",
          normalizedPayload: {
            name: "Malformed Co",
            employee_count: "150.5",
            founded: "c. 2018",
          },
          rawPayload: {},
          sourceRunId: "test_malformed_1",
        },
        {
          entityType: "company",
          entityKey: "smallshop.io",
          provider: "parallel",
          operation: "company_profile",
          completedAt: new Date(),
          outcome: "failed",
          normalizedPayload: null,
          rawPayload: { error: "404 domain parked" },
          sourceRunId: "test_failed_1",
        },
      ],
      client
    );

    const [malformed] = await client.query<{
      headcount: number | null;
      founded: number | null;
    }>(
      "SELECT headcount, founded FROM gtm.company_enrichment_current WHERE domain = 'malformed.example'"
    );
    expect(malformed?.headcount).toBeNull();
    expect(malformed?.founded).toBeNull();

    // Failed domain `smallshop.io` must be excluded from Stage 1 cohort during 14d cooldown
    const cohort = await client.query<{ domain: string }>(
      buildCompanyCohortSql({ fetchLimit: 50, force: false, dialect: "postgres" })
    );
    const domains = cohort.map((r) => r.domain);
    expect(domains).toContain("stripe.com");
    expect(domains).toContain("monzo.com");
    expect(domains).not.toContain("smallshop.io");
    expect(domains).not.toContain("gmail.com");
    expect(domains).not.toContain("stanford.edu");
    expect(domains).not.toContain("solo-founder.ai");

    // Remove synthetic malformed test row before Stage 1-3 E2E test
    await client.execute(
      "DELETE FROM gtm.enrichment_events WHERE entity_key IN ('malformed.example', 'smallshop.io')"
    );
  });

  test("Stage 1 -> Stage 2 -> Stage 3 end-to-end with $0-spend CRM replay after simulated Attio failure", async () => {
    process.env.ENVIRONMENT = "production";
    process.env.IS_DEV = "false";

    // Stage 1 Run 1: simulate Attio 429 on monzo.com
    let failMonzo = true;
    const stage1First = await runCompanyEnrichment(
      { fetchLimit: 50, mock: true },
      {
        warehouse: client,
        postSlack: async () => {},
        writeCompany: async (co) => {
          if (failMonzo && co.domain === "monzo.com") {
            throw new Error("Attio upsert failed (429): rate limit");
          }
          return { status: "written", recordId: `attio_co_${co.domain}` };
        },
      }
    );

    expect(stage1First.submitted).toBe(6);
    expect(stage1First.ledgerStats?.written).toBe(6);
    expect(stage1First.crm?.ok).toBe(5);
    expect(stage1First.crm?.failed).toBe(1);

    // Stage 1 Run 2: monzo.com replays from ledger at $0.00 Parallel spend!
    failMonzo = false;
    const stage1Replay = await runCompanyEnrichment(
      { fetchLimit: 50, mock: true },
      {
        warehouse: client,
        postSlack: async () => {},
        writeCompany: async (co) => ({
          status: "written",
          recordId: `attio_co_${co.domain}`,
        }),
      }
    );

    expect(stage1Replay.submitted).toBe(0);
    expect(stage1Replay.ledgerStats?.written).toBe(0);
    expect(stage1Replay.crm?.ok).toBe(1);
    expect(stage1Replay.crm?.replayedFromLedger).toBe(1);

    const [monzoSync] = await client.query<{
      status: string;
      attempts: number;
      crm_record_id: string | null;
    }>(
      "SELECT status, attempts, crm_record_id FROM gtm.crm_sync_state WHERE entity_type = 'company' AND entity_key = 'monzo.com'"
    );
    expect(monzoSync).toEqual({
      status: "synced",
      attempts: 2,
      crm_record_id: "attio_co_monzo.com",
    });

    // Stage 2: enriches people only at companies with >= 100 headcount
    const stage2 = await runPeopleEnrichment(
      { fetchLimit: 50, mock: true },
      {
        warehouse: client,
        postSlack: async () => {},
        writePerson: async (email) => ({
          status: "written",
          recordId: `attio_pe_${email}`,
        }),
      }
    );
    expect(stage2.submitted ?? 0).toBeGreaterThan(0);
    expect(stage2.crm?.ok).toBe(stage2.submitted ?? -1);

    // Stage 3 Run 1: scores all 6 companies, persists score_breakdown, simulates Attio fail on stripe.com
    let failStripeScore = true;
    const stage3First = await runScoreCompanies(
      { limit: 50 },
      {
        warehouse: client,
        postSlack: async () => {},
        writeScore: async (score) => {
          if (failStripeScore && score.domain === "stripe.com") {
            throw new Error("Attio upsert failed (503): unavailable");
          }
          return { status: "written", recordId: `attio_sc_${score.domain}` };
        },
      }
    );

    expect(stage3First.scored).toBe(6);
    expect(stage3First.changed).toBe(6);
    expect(stage3First.fundingCapped).toBe(1);
    expect(stage3First.crm?.ok).toBe(5);
    expect(stage3First.crm?.failed).toBe(1);

    const [tinySnapshot] = await client.query<{
      score_breakdown: { fundingCapped: boolean; fit: { fundingPts: number } };
    }>(
      "SELECT score_breakdown FROM gtm.company_scores_current WHERE domain = 'tinyhallucination.io'"
    );
    expect(tinySnapshot?.score_breakdown?.fundingCapped).toBe(true);
    expect(tinySnapshot?.score_breakdown?.fit?.fundingPts).toBe(0);

    // Stage 3 Run 2: scores are unchanged (delta-skipped in warehouse), YET stripe.com replays to Attio!
    failStripeScore = false;
    const stage3Replay = await runScoreCompanies(
      { limit: 50 },
      {
        warehouse: client,
        postSlack: async () => {},
        writeScore: async (score) => ({
          status: "written",
          recordId: `attio_sc_${score.domain}`,
        }),
      }
    );

    expect(stage3Replay.changed).toBe(0);
    expect(stage3Replay.unchanged).toBe(6);
    expect(stage3Replay.ledgerStats?.written).toBe(0);
    expect(stage3Replay.crm?.ok).toBe(1);
    expect(stage3Replay.crm?.replayedFromLedger).toBe(1);

    // Stage 3 Run 3: fully synced — zero ledger writes, zero CRM writes
    const stage3Steady = await runScoreCompanies(
      { limit: 50 },
      {
        warehouse: client,
        postSlack: async () => {},
        writeScore: async (score) => ({
          status: "written",
          recordId: `attio_sc_${score.domain}`,
        }),
      }
    );
    expect(stage3Steady.changed).toBe(0);
    expect(stage3Steady.crm?.ok).toBe(0);
    expect(stage3Steady.crm?.failed).toBe(0);
  });
});
