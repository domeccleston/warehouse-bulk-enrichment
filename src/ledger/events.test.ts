import { describe, expect, test } from "bun:test";
import { REDSHIFT_MAX_SQL_BYTES } from "../warehouse/sql";
import type { WarehouseClient } from "../warehouse/types";
import { buildCrmSyncBatchUpsert, crmSyncKey } from "./crm-sync";
import {
  buildLedgerBatchUpsert,
  buildLedgerUpsertSql,
  enrichmentEventId,
  recordEnrichmentEvent,
  recordEnrichmentEventsBatch,
  type EnrichmentLedgerEvent,
} from "./events";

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
    expect(rsSql).toContain("WHERE NOT EXISTS");
    expect(rsSql).toContain("JSON_PARSE(");
  });

  test("batches Postgres parameterized inserts and chunks Redshift statements under 85 KB", () => {
    const events: EnrichmentLedgerEvent[] = Array.from({ length: 5 }, (_, i) => ({
      ...SAMPLE_EVENT,
      entityKey: `co-${i}.com`,
      sourceRunId: `run_${i}`,
      rawPayload: { blob: "a".repeat(25_000) },
    }));

    const pgBatches = buildLedgerBatchUpsert(events, "postgres", {
      postgresBatchSize: 2,
    });
    expect(pgBatches).toHaveLength(3);
    expect(pgBatches[0]!.rowCount).toBe(2);
    expect(pgBatches[0]!.params).toHaveLength(28);
    expect(pgBatches[0]!.sql).toContain("$28");

    const rsBatches = buildLedgerBatchUpsert(events, "redshift");
    expect(rsBatches.length).toBeGreaterThan(1);
    for (const batch of rsBatches) {
      expect(Buffer.byteLength(batch.sql, "utf8")).toBeLessThanOrEqual(
        REDSHIFT_MAX_SQL_BYTES
      );
    }
  });

  test("skips warehouse writes unless ENVIRONMENT=production", async () => {
    const executed: Array<{ sql: string; params?: unknown[] }> = [];
    const fakeWarehouse: WarehouseClient = {
      dialect: "postgres",
      query: async () => [],
      execute: async (sql, opts) => {
        executed.push({ sql, params: opts?.params });
      },
    };

    const prevEnv = process.env.ENVIRONMENT;
    try {
      process.env.ENVIRONMENT = "development";
      const devResult = await recordEnrichmentEvent(SAMPLE_EVENT, fakeWarehouse);
      expect(devResult.status).toBe("skipped");
      expect(executed).toHaveLength(0);

      process.env.ENVIRONMENT = "production";
      const batchResult = await recordEnrichmentEventsBatch(
        [SAMPLE_EVENT, { ...SAMPLE_EVENT, entityKey: "linear.app", sourceRunId: "run_2" }],
        fakeWarehouse
      );
      expect(batchResult.written).toBe(2);
      expect(executed).toHaveLength(1);
      expect(executed[0]!.params).toHaveLength(28);
    } finally {
      process.env.ENVIRONMENT = prevEnv;
    }
  });
});

describe("CRM sync state ledger", () => {
  test("builds deterministic sync keys and dialect-appropriate batch upserts", () => {
    const k1 = crmSyncKey("Attio", "company", "Stripe.COM ", "ev_1");
    const k2 = crmSyncKey("attio", "company", "stripe.com", "ev_1");
    expect(k1).toBe(k2);
    expect(k1).toHaveLength(64);

    const record = {
      entityType: "company" as const,
      entityKey: "monzo.com",
      targetCrm: "attio",
      sourceEventId: "ev_monzo",
      status: "failed" as const,
      lastError: "Attio 429 rate limit",
      syncedAt: null,
    };

    const pgBatches = buildCrmSyncBatchUpsert([record], "postgres");
    expect(pgBatches).toHaveLength(1);
    expect(pgBatches[0]!.sql).toContain("ON CONFLICT (sync_key) DO UPDATE");
    expect(pgBatches[0]!.params).toHaveLength(9);

    const rsBatches = buildCrmSyncBatchUpsert([record], "redshift");
    expect(rsBatches).toHaveLength(1);
    expect(rsBatches[0]!.sql).toContain("MERGE INTO gtm.crm_sync_state");
  });
});
