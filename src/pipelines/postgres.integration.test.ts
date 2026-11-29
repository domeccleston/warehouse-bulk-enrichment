import { afterAll, beforeAll, describe, expect, test } from "bun:test";
import { readFileSync } from "node:fs";
import { join } from "node:path";
import { buildCompanyCohortSql } from "../config/cohorts";
import { AttioHttpError } from "../integrations/attio/client";
import { fetchUnsyncedPeople } from "../ledger/crm-sync";
import { recordEnrichmentEventsBatch } from "../ledger/events";
import { parseSqlStatements, runMigrations } from "../warehouse/migrations";
import { PostgresWarehouseClient } from "../warehouse/postgres";
import { runCompanyEnrichment } from "./company-enrichment";
import { runPeopleEnrichment } from "./people-enrichment";
import { runScoreCompanies } from "./score-companies";

// Strictly opt-in via TEST_DATABASE_URL so Bun's automatic `.env` loading of
// DATABASE_URL can never wipe a developer's staging or production database.
const TEST_DATABASE_URL = process.env.TEST_DATABASE_URL;
const describePg = TEST_DATABASE_URL ? describe : describe.skip;

describePg("PostgreSQL integration: migrations, view safety, ledger-to-CRM replay, and scoring", () => {
  let client: PostgresWarehouseClient;
  const prevEnv = process.env.ENVIRONMENT;
  const prevDev = process.env.IS_DEV;
  const prevAttio = process.env.ATTIO_API_KEY;

  beforeAll(async () => {
    client = new PostgresWarehouseClient(TEST_DATABASE_URL);
    await client.execute("DROP SCHEMA IF EXISTS gtm CASCADE");
    await client.execute("DROP SCHEMA IF EXISTS analytics CASCADE");
  });

  afterAll(async () => {
    process.env.ENVIRONMENT = prevEnv;
    process.env.IS_DEV = prevDev;
    if (prevAttio === undefined) delete process.env.ATTIO_API_KEY;
    else process.env.ATTIO_API_KEY = prevAttio;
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
    expect(Number(countRow?.cnt)).toBeGreaterThan(40);
  });

  test("guards view integer casts, enforces failed cooldown, and rolls up contractor subdomains", async () => {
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

    const cohort = await client.query<{ domain: string }>(
      buildCompanyCohortSql({ fetchLimit: 50, force: false, dialect: "postgres" })
    );
    const domains = cohort.map((r) => r.domain);
    expect(domains).toContain("stripe.com");
    expect(domains).toContain("monzo.com");
    // Contractor subdomain `partners.acme.com` rolls up into parent `acme.com`
    expect(domains).toContain("acme.com");
    expect(domains).not.toContain("partners.acme.com");
    // Cooldown + personal/academic/single-user filters
    expect(domains).not.toContain("smallshop.io");
    expect(domains).not.toContain("gmail.com");
    expect(domains).not.toContain("stanford.edu");
    expect(domains).not.toContain("solo-founder.ai");

    await client.execute(
      "DELETE FROM gtm.enrichment_events WHERE entity_key IN ('malformed.example', 'smallshop.io')"
    );
  });

  test("Stage 1 -> Stage 2 -> Stage 3 E2E: dead-letter 4xx, $0 replay, no_data skip, full_name, and same-day score updates", async () => {
    process.env.ENVIRONMENT = "production";
    process.env.IS_DEV = "false";
    delete process.env.ATTIO_API_KEY;

    // Stage 1 Run 1: transient 429 on monzo.com, permanent 400 on linear.app
    let failMonzo = true;
    const stage1First = await runCompanyEnrichment(
      { fetchLimit: 50, mock: true },
      {
        warehouse: client,
        postSlack: async () => {},
        writeCompany: async (co) => {
          if (failMonzo && co.domain === "monzo.com") {
            throw new AttioHttpError(429, "rate limit");
          }
          if (co.domain === "linear.app") {
            throw new AttioHttpError(400, "invalid attribute");
          }
          return { status: "written", recordId: `attio_co_${co.domain}` };
        },
      }
    );

    expect(stage1First.submitted).toBe(6);
    expect(stage1First.ledgerStats?.written).toBe(6);
    expect(stage1First.crm?.ok).toBe(4);
    expect(stage1First.crm?.failed).toBe(2);

    // Stage 1 Run 2: monzo.com replays at $0 Parallel spend; linear.app stays dead-lettered!
    failMonzo = false;
    const attemptedOnReplay: string[] = [];
    const stage1Replay = await runCompanyEnrichment(
      { fetchLimit: 50, mock: true },
      {
        warehouse: client,
        postSlack: async () => {},
        writeCompany: async (co) => {
          attemptedOnReplay.push(co.domain);
          return { status: "written", recordId: `attio_co_${co.domain}` };
        },
      }
    );

    expect(stage1Replay.submitted).toBe(0);
    expect(stage1Replay.crm?.ok).toBe(1);
    expect(stage1Replay.crm?.replayedFromLedger).toBe(1);
    expect(attemptedOnReplay).toEqual(["monzo.com"]);

    const syncRows = await client.query<{
      entity_key: string;
      status: string;
      attempts: number;
      crm_record_id: string | null;
    }>(
      "SELECT entity_key, status, attempts, crm_record_id FROM gtm.crm_sync_state WHERE entity_type = 'company' AND entity_key IN ('monzo.com', 'linear.app') ORDER BY entity_key"
    );
    expect(syncRows).toEqual([
      {
        entity_key: "linear.app",
        status: "failed_permanent",
        attempts: 1,
        crm_record_id: null,
      },
      {
        entity_key: "monzo.com",
        status: "synced",
        attempts: 2,
        crm_record_id: "attio_co_monzo.com",
      },
    ]);

    // Stage 2: enriches people at >= 100 HC companies, passes full_name, skips no_data in CRM
    const projectedPeople: Array<{ email: string; fullName?: string }> = [];
    const stage2 = await runPeopleEnrichment(
      { fetchLimit: 100, mock: true },
      {
        warehouse: client,
        postSlack: async () => {},
        writePerson: async (email, person) => {
          projectedPeople.push({ email, fullName: person.full_name });
          return { status: "written", recordId: `attio_pe_${email}` };
        },
      }
    );
    expect(stage2.submitted ?? 0).toBeGreaterThan(30);
    expect(stage2.crm?.ok).toBe(stage2.submitted ?? -1);
    expect(projectedPeople.find((p) => p.email === "ada@stripe.com")?.fullName).toBe(
      "Ada Lovelace"
    );

    // Verify `no_data` people never enter Attio projection
    await recordEnrichmentEventsBatch(
      [
        {
          entityType: "person",
          entityKey: "nodata@stripe.com",
          provider: "parallel",
          operation: "person_profile",
          completedAt: new Date(),
          outcome: "no_data",
          normalizedPayload: { employment_type: "No data found" },
          rawPayload: {},
          sourceRunId: "test_nodata_person",
        },
      ],
      client
    );
    const unsyncedAfterNoData = await fetchUnsyncedPeople(client, { limit: 100 });
    expect(unsyncedAfterNoData.some((p) => p.email === "nodata@stripe.com")).toBe(false);

    // Stage 3 Run 1: produces A+, A, B, C grades, caps tinyhallucination.io, simulates Attio 503
    let failStripeScore = true;
    const stage3First = await runScoreCompanies(
      { limit: 50 },
      {
        warehouse: client,
        postSlack: async () => {},
        writeScore: async (score) => {
          if (failStripeScore && score.domain === "stripe.com") {
            throw new AttioHttpError(503, "unavailable");
          }
          return { status: "written", recordId: `attio_sc_${score.domain}` };
        },
      }
    );

    expect(stage3First.scored).toBe(6);
    expect(stage3First.changed).toBe(6);
    expect(stage3First.fundingCapped).toBe(1);
    expect(stage3First.gradeCounts["A+"]).toBeGreaterThanOrEqual(1);
    expect(stage3First.gradeCounts.A).toBeGreaterThanOrEqual(1);
    expect(stage3First.gradeCounts.B).toBeGreaterThanOrEqual(1);
    expect(stage3First.gradeCounts.C).toBeGreaterThanOrEqual(1);
    expect(stage3First.crm?.ok).toBe(5);
    expect(stage3First.crm?.failed).toBe(1);

    // Stage 3 Run 2: scores unchanged, yet stripe.com replays to Attio at $0 spend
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
    expect(stage3Replay.crm?.ok).toBe(1);
    expect(stage3Replay.crm?.replayedFromLedger).toBe(1);

    // Stage 3 Run 3: same-day `--force` rerun persists new snapshots & re-projects to Attio!
    const stage3Force = await runScoreCompanies(
      { limit: 50, forceAll: true },
      {
        warehouse: client,
        postSlack: async () => {},
        writeScore: async (score) => ({
          status: "written",
          recordId: `attio_sc_${score.domain}`,
        }),
      }
    );
    expect(stage3Force.changed).toBe(6);
    expect(stage3Force.ledgerStats?.written).toBe(6);
    expect(stage3Force.crm?.ok).toBe(6);

    const [snapshotCount] = await client.query<{ cnt: string }>(
      "SELECT COUNT(*) AS cnt FROM gtm.company_score_snapshots"
    );
    expect(Number(snapshotCount?.cnt)).toBe(12);
  });
});
