import { describe, expect, test } from "bun:test";
import {
  buildLedgerUpsertSql,
  enrichmentEventId,
  recordEnrichmentEvent,
  type EnrichmentLedgerEvent,
} from "./events";
import type { WarehouseClient } from "../warehouse/types";

const SAMPLE_EVENT: EnrichmentLedgerEvent = {
  entityType: "company",
  entityKey: "Stripe.COM ",
  provider: "parallel",
  operation: "company_profile",
  completedAt: "2026-11-29T05:00:00.000Z",
  outcome: "completed",
  normalizedPayload: { name: "Stripe", employee_count: 8000 },
  rawPayload: { name: "Stripe" },
  sourceRunId: "run_abc123",
};

describe("enrichment ledger", () => {
  test("derives deterministic SHA-256 event_id invariant to key casing", () => {
    const a = enrichmentEventId(SAMPLE_EVENT);
    const b = enrichmentEventId({ ...SAMPLE_EVENT, entityKey: "stripe.com" });
    expect(a).toBe(b);
    expect(a).toHaveLength(64);
  });

  test("generates dialect-specific idempotent SQL for Postgres and Redshift", () => {
    const pgSql = buildLedgerUpsertSql(SAMPLE_EVENT, "postgres");
    expect(pgSql).toContain("INSERT INTO gtm.enrichment_events");
    expect(pgSql).toContain("ON CONFLICT (event_id) DO NOTHING");
    expect(pgSql).toContain("::JSONB");

    const rsSql = buildLedgerUpsertSql(SAMPLE_EVENT, "redshift");
    expect(rsSql).toContain("MERGE INTO gtm.enrichment_events");
    expect(rsSql).toContain("JSON_PARSE(");
  });

  test("skips warehouse writes unless ENVIRONMENT=production", async () => {
    const executed: string[] = [];
    const fakeWarehouse: WarehouseClient = {
      dialect: "postgres",
      query: async () => [],
      execute: async (sql) => {
        executed.push(sql);
      },
    };

    const prevEnv = process.env.ENVIRONMENT;
    try {
      process.env.ENVIRONMENT = "development";
      const devResult = await recordEnrichmentEvent(SAMPLE_EVENT, fakeWarehouse);
      expect(devResult.status).toBe("skipped");
      expect(executed).toHaveLength(0);

      process.env.ENVIRONMENT = "production";
      const prodResult = await recordEnrichmentEvent(SAMPLE_EVENT, fakeWarehouse);
      expect(prodResult.status).toBe("written");
      expect(executed).toHaveLength(1);
    } finally {
      process.env.ENVIRONMENT = prevEnv;
    }
  });
});
